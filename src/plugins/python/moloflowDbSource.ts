// src/plugins/python/moloflowDbSource.ts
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

    def _resolve_enterprise(self):
        main_mod = sys.modules.get("__main__")
        ctx_var = getattr(main_mod, "_CURRENT_BOT_KEY", None)
        ent_map = getattr(main_mod, "_BOT_ENTERPRISES", None)
        if ctx_var is not None and isinstance(ent_map, dict):
            bot_k = ctx_var.get("")
            if bot_k and ent_map.get(bot_k):
                return ent_map[bot_k]
        return self._client.enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

    def _http_sync(self, body):
        import urllib.request
        from urllib.parse import quote

        url = (os.environ.get("MOLO_API_URL") or self._client.url or "http://127.0.0.1:4000").rstrip("/")
        token = os.environ.get("MOLO_DB_TOKEN", "") or self._client.token
        ent = self._resolve_enterprise()
        if not ent:
            raise MoloDBError("MOLO_ENTERPRISE_ID не задан")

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
                data = json.loads(res.read().decode("utf-8"))
                if not data.get("success", True):
                    raise MoloDBError(data.get("message") or "MoloDB Error")
                return data
        except MoloDBError:
            raise
        except Exception as err:
            raise MoloDBError(f"MoloDB error: {err}") from None

    async def _acall(self, body):
        main_mod = sys.modules.get("__main__")
        bridge_fn = getattr(main_mod, "gateway_db_op", None)
        if bridge_fn:
            ent = self._resolve_enterprise()
            if not ent:
                raise MoloDBError("enterpriseId не определён")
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

        return await asyncio.to_thread(self._http_sync, body)

    def _call(self, body):
        main_mod = sys.modules.get("__main__")
        if getattr(main_mod, "gateway_db_op", None):
            raise MoloDBError(
                "В среде Pyodide используйте async-методы с await: afind(), afind_one(), ainsert(), aupdate(), adelete(), acount()"
            )
        return self._http_sync(body)

    async def afind(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip, "withTotal": False}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        return (await self._acall(body)).get("items", [])

    def find(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip, "withTotal": False}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        return self._call(body).get("items", [])

    async def apage(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = await self._acall(body)
        return {"items": res.get("items", []), "total": res.get("total"), "limit": res.get("limit"), "skip": res.get("skip")}

    def page(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = self._call(body)
        return {"items": res.get("items", []), "total": res.get("total"), "limit": res.get("limit"), "skip": res.get("skip")}

    async def afind_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort:
            body["sort"] = sort
        return (await self._acall(body)).get("item")

    def find_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort:
            body["sort"] = sort
        return self._call(body).get("item")

    async def aget(self, id):
        return (await self._acall({"op": "get", "id": id})).get("item")

    def get(self, id):
        return self._call({"op": "get", "id": id}).get("item")

    async def acount(self, filter=None):
        return (await self._acall({"op": "count", "filter": filter or {}})).get("count", 0)

    def count(self, filter=None):
        return self._call({"op": "count", "filter": filter or {}}).get("count", 0)

    async def ainsert(self, doc):
        return (await self._acall({"op": "insert", "doc": doc})).get("item")

    def insert(self, doc):
        return self._call({"op": "insert", "doc": doc}).get("item")

    async def ainsert_many(self, docs):
        return (await self._acall({"op": "insertMany", "docs": docs})).get("items", [])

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
