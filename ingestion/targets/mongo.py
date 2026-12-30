"""MongoDB catalog inspection and idempotent application of approved changes."""

from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256

from ..models import Target, canonical
from .common import Column, Index, Snapshot
from .bson_values import Projection
from .mongo_write import OrderedWriter


def _validator(options):
    predicate = options.get("validator", {})
    schema = predicate.get("$jsonSchema", {})
    required = schema.get("required", [])
    props = schema.get("properties", {})
    types = []
    for key in sorted(set(required) | set(props)):
        kinds = props.get(key, {}).get("bsonType", [])
        kinds = [kinds] if isinstance(kinds, str) else list(kinds)
        if key in required:
            kinds.append("required")
        types.append((key, tuple(kinds)))
    strict = (
        options.get("validationLevel", "strict") == "strict"
        and options.get("validationAction", "error") == "error"
    )
    trusted = strict and "run_id" in required and set(dict(types)["run_id"]) == {"string", "required"}
    return trusted, tuple(types)


def _index(spec):
    from bson import BSON

    extra = {k: v for k, v in spec.items() if k not in ("key", "name", "unique", "ns", "v", "background")}
    fingerprint = sha256(BSON.encode(extra)).hexdigest() if extra else None
    return Index(spec["name"], tuple(spec["key"].items()), spec.get("unique", False), condition=fingerprint)


class MongoAdapter:
    document_limit = 16 << 20

    def __init__(self, known_target):
        self.known_target = known_target

    @contextmanager
    def _connect(self, target, connection):
        from pymongo import MongoClient, ReadPreference
        from pymongo.read_concern import ReadConcern
        from pymongo.write_concern import WriteConcern
        from pymongo.errors import ConnectionFailure, OperationFailure, PyMongoError

        try:
            client = MongoClient(
                connection.value,
                appname="ingestion-v2",
                tz_aware=True,
                retryWrites=False,
                serverSelectionTimeoutMS=5000,
                connectTimeoutMS=5000,
                socketTimeoutMS=45000,
            )
        except Exception:
            raise ValueError("Invalid MongoDB connection") from None
        try:
            with client:
                if not client.write_concern.acknowledged:
                    raise ValueError("Unacknowledged writes forbidden")
                db = client.get_database(
                    target.database,
                    read_preference=ReadPreference.PRIMARY,
                    read_concern=ReadConcern("majority"),
                    write_concern=WriteConcern(w="majority", wtimeout=30000),
                )
                hello = client.admin.command("hello")
                host, port = client.address
                endpoints = sorted(hello.get("hosts") or [f"{host.lower()}:{port}"])
                instance = canonical([hello.get("setName"), endpoints])
                yield db[target.name], instance, hello
        except ConnectionFailure:
            raise ConnectionError("TRANSIENT") from None
        except OperationFailure as e:
            raise RuntimeError("AUTH" if e.code in (13, 18) else "MONGO_COMMAND") from None
        except PyMongoError:
            raise RuntimeError("MONGO_DRIVER") from None

    def inspect(self, target, connection):
        with self._connect(target, connection) as session:
            return self._snapshot(target, *session, review=True)

    def _snapshot(self, target, col, instance, hello, *, review=False):
        from bson import BSON

        info = next(col.database.list_collections(filter={"name": target.name}), None)
        wire = hello["maxWireVersion"]
        if info is None:
            return Snapshot(target, instance, wire_version=wire)
        options = info.get("options", {})
        uid = info.get("info", {}).get("uuid")
        if not uid or info["type"] != "collection" or options.get("capped") or options.get("collation"):
            raise ValueError("Unsupported collection or missing UUID")
        oid = bytes(uid).hex()
        indexes = tuple(sorted((_index(s) for s in col.list_indexes()), key=lambda i: i.name))
        blockers = []
        if not any(i.name == "_id_" and i.keys == (("_id", 1),) for i in indexes):
            blockers.append("Missing _id index")
        trusted, types = _validator(options)
        evidence = ""
        if review:
            if self.known_target(instance, oid):
                evidence = "历史审批或已核验运行命中，读取 0 条"
            elif trusted:
                evidence = "必填 run_id 校验器，读取 0 条"
            else:
                n = 0
                with col.find({}, {"_id": 1, "run_id": 1}).limit(1000) as rows:
                    for n, doc in enumerate(rows, 1):
                        if not isinstance(doc.get("run_id"), str) or not doc["run_id"]:
                            blockers.append("Missing or invalid run_id; adapt historical documents first")
                            break
                verdict = "发现反例" if blockers else "样本内未发现反例"
                evidence = (
                    f"外部存量集合须先确认已完成外部脚本适配，抽查 {n} 条，{verdict}"
                    if n
                    else "空集合，读取 0 条"
                )
        columns = (Column("_id", "dynamic", False), Column("run_id", "string", False))
        return Snapshot(
            target,
            instance,
            oid,
            columns,
            indexes,
            blockers=tuple(blockers),
            options_digest=sha256(BSON.encode(options)).hexdigest() if options else "",
            evidence=evidence,
            validator_types=types,
            wire_version=wire,
        )

    @contextmanager
    def bind(self, connection, rules, options, recorded=None, *, apply=False, checkpoint=None, read_only=False):
        identity = rules["target_identity"]
        target = Target.from_identity(identity)
        with self._connect(target, connection) as session:
            col, instance, hello = session
            if instance != identity["instance"]:
                raise ValueError("INSTANCE_CHANGED")
            if read_only:
                snap = self._snapshot(target, *session)
                expected_oid = (recorded or {}).get("object_id") or rules["approved_changes"]["before"]["object_id"]
                if not snap.object_id or (expected_oid and snap.object_id != expected_oid) or snap.blockers:
                    raise ValueError("STRUCTURE_CHANGED")
                yield OrderedWriter(
                    col, Projection(rules, snap.wire_version >= 13), rules["policies"], hello, options
                )
                return
            if options["max_document_bytes"] > hello["maxBsonObjectSize"]:
                raise ValueError("DOCUMENT_LIMIT")
            snap = self._apply(target, session, rules["approved_changes"], recorded, apply, checkpoint)
            # On a plain collection, an ordered retry cannot hide a validator
            # or secondary index failure behind a duplicate _id.
            plain = not snap.options_digest and all(idx.name == "_id_" for idx in snap.indexes)
            yield OrderedWriter(
                col, Projection(rules, snap.wire_version >= 13, for_insert=True),
                rules["policies"], hello, options, plain=plain,
            )

    def _apply(self, target, session, changes, recorded, apply, checkpoint):
        col = session[0]
        before = changes["before"]
        oid = (recorded or {}).get("object_id") or before["object_id"]
        expected = before["options_digest"]
        existing = {i["name"]: i for i in before["indexes"]}
        actions = changes["ordered_actions"]
        if before["object_id"] is None:
            existing["_id_"] = asdict(Index("_id_", (("_id", 1),)))
        additions = [a["index"] for a in actions if a["op"] == "index"]
        snap = self._snapshot(target, *session)
        if snap.object_id and not oid and not self.known_target(snap.instance, snap.object_id):
            # A concurrent create (or lost DDL reply) must meet the same bounded admission gate.
            snap = self._snapshot(target, *session, review=True)
        if snap.object_id is None:
            if oid or not apply or not actions or actions[0]["op"] != "create":
                raise ValueError("COLLECTION_CHANGED")
            col.database.create_collection(target.name, check_exists=False)
            snap = self._snapshot(target, *session)
        while True:
            if (
                not snap.object_id
                or oid
                and snap.object_id != oid
                or snap.options_digest != expected
                or snap.blockers
            ):
                raise ValueError("STRUCTURE_CHANGED")
            oid = snap.object_id
            actual = {i.name: asdict(i) for i in snap.indexes}
            n = len(actual) - len(existing)
            wanted = existing | {i["name"]: i for i in additions[:n]}
            if not 0 <= n <= len(additions) or canonical(actual) != canonical(wanted):
                raise ValueError("INDEX_CHANGED")
            if recorded and n < recorded.get("indexes", 0):
                raise ValueError("INDEX_CHANGED")
            if checkpoint:
                checkpoint(oid, n)
            if n == len(additions):
                return snap
            if not apply or recorded and recorded.get("complete"):
                raise ValueError("INDEX_CHANGED")
            idx = additions[n]
            col.create_index([tuple(pair) for pair in idx["keys"]], name=idx["name"])
            snap = self._snapshot(target, *session)
