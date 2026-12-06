// src/plugins/python/moloflowDbSource.ts
// Встроенный Python-клиент MoloDB для нативного Python 3 и Pyodide
export const MOLOFLOW_DB_PY_SOURCE = String.raw`# moloflow_db.py
import asyncio
import json
import os
import sys


class MoloDBError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class Collection:
    def __init__(self, client, db_name, name):
        self._client = client
        self._db = db_name
        self._name = name

    @staticmethod
    def _target(target):
        return {"id": target} if isinstance(target, str) else {"filter": target or {}}

    async def _acall(self, body):
        main_mod = sys.modules.get("__main__")
        bridge_fn = getattr(main_mod, "gateway_db_op", None)
        if bridge_fn:
            ent = self._client.enterprise
            ctx_var = getattr(main_mod, "_CURRENT_BOT_KEY", None)
            ent_map = getattr(main_mod, "_BOT_ENTERPRISES", None)
            if ctx_var is not None and isinstance(ent_map, dict):
                bot_k = ctx_var.get("")
                if bot_k and ent_map.get(bot_k):
                    ent = ent_map[bot_k]
            raw = await bridge_fn(
                ent,
                self._db,
                self._name,
                json.dumps(body, ensure_ascii=False),
            )
            res = json.loads(str(raw) or "{}")
            if not res.get("success", True):
                raise MoloDBError(res.get("message") or "MoloDB Error")
            return res

        url = (os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        token = os.environ.get("MOLO_DB_TOKEN", "")
        ent = self._client.enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

        def _do_http():
            import urllib.request
            from urllib.parse import quote

            req = urllib.request.Request(
                f"{url}/api/v1/internal/molodb/{quote(str(ent), safe='')}/{quote(str(self._db), safe='')}/{quote(str(self._name), safe='')}",
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "x-molo-db-token": token,
                },
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=25) as res:
                    return json.loads(res.read().decode("utf-8"))
            except Exception as err:
                raise MoloDBError(f"MoloDB error: {err}") from None

        return await asyncio.to_thread(_do_http)

    def _call(self, body):
        return asyncio.run(self._acall(body))

    async def afind(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip, "withTotal": False}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = await self._acall(body)
        return res.get("items", [])

    def find(self, *args, **kwargs):
        body = {
            "op": "find",
            "filter": args[0] if args else kwargs.get("filter", {}),
            "limit": kwargs.get("limit", 50),
            "skip": kwargs.get("skip", 0),
            "withTotal": False,
        }
        if "sort" in kwargs:
            body["sort"] = kwargs["sort"]
        if "search" in kwargs:
            body["search"] = kwargs["search"]
        return self._call(body).get("items", [])

    async def apage(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = await self._acall(body)
        return {
            "items": res.get("items", []),
            "total": res.get("total"),
            "limit": res.get("limit"),
            "skip": res.get("skip"),
        }

    def page(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = self._call(body)
        return {
            "items": res.get("items", []),
            "total": res.get("total"),
            "limit": res.get("limit"),
            "skip": res.get("skip"),
        }

    async def afind_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort:
            body["sort"] = sort
        res = await self._acall(body)
        return res.get("item")

    def find_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort:
            body["sort"] = sort
        return self._call(body).get("item")

    async def aget(self, id):
        res = await self._acall({"op": "get", "id": id})
        return res.get("item")

    def get(self, id):
        return self._call({"op": "get", "id": id}).get("item")

    async def acount(self, filter=None):
        res = await self._acall({"op": "count", "filter": filter or {}})
        return res.get("count", 0)

    def count(self, filter=None):
        return self._call({"op": "count", "filter": filter or {}}).get("count", 0)

    async def ainsert(self, doc):
        res = await self._acall({"op": "insert", "doc": doc})
        return res.get("item")

    def insert(self, doc):
        return self._call({"op": "insert", "doc": doc}).get("item")

    async def ainsert_many(self, docs):
        res = await self._acall({"op": "insertMany", "docs": docs})
        return res.get("items", [])

    def insert_many(self, docs):
        return self._call({"op": "insertMany", "docs": docs}).get("items", [])

    async def aupdate(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc:
            body["inc"] = inc
        if unset:
            body["unset"] = unset
        res = await self._acall(body)
        res.pop("success", None)
        return res

    def update(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc:
            body["inc"] = inc
        if unset:
            body["unset"] = unset
        res = self._call(body)
        res.pop("success", None)
        return res

    async def adelete(self, target, many=False):
        res = await self._acall({"op": "delete", "many": many, **self._target(target)})
        res.pop("success", None)
        return res

    def delete(self, target, many=False):
        res = self._call({"op": "delete", "many": many, **self._target(target)})
        res.pop("success", None)
        return res

    async def aclear(self):
        res = await self._acall({"op": "delete", "filter": {}, "many": True, "all": True})
        res.pop("success", None)
        return res

    def clear(self):
        res = self._call({"op": "delete", "filter": {}, "many": True, "all": True})
        res.pop("success", None)
        return res


class Database:
    def __init__(self, client, name):
        self._client = client
        self._name = name

    def collection(self, name):
        return Collection(self._client, self._name, name)

    __getitem__ = collection

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return self.collection(name)


class MoloDB:
    def __init__(self, url=None, token=None, enterprise=None):
        self.url = (url or os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        self.token = token or os.environ.get("MOLO_DB_TOKEN", "")
        self.enterprise = enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

    def configure(self, ent_id):
        self.enterprise = str(ent_id or "")

    def __call__(self, name):
        return Database(self, name)


db = MoloDB()
`
