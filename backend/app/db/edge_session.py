"""Transactional capture and replay for store-local API writes."""
import uuid

from sqlalchemy import event, inspect, JSON
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session


_INFRASTRUCTURE = {
    "audit_events", "sync_outbox", "auth_events", "auth_sessions", "security_tokens",
    "security_email_deliveries", "local_replication_state", "local_replication_outbox",
    "edge_replication_inbox", "edge_replication_outbox", "edge_replication_checkpoints",
}


@event.listens_for(Session, "before_flush")
def track_store_entities(session, flush_context, instances):
    capture = session.info.get("edge_request")
    replay = session.info.get("edge_replay")
    if not capture and not replay:
        return
    records = session.info.setdefault("edge_entities", [])
    if capture:
        changed = session.info.setdefault("edge_changed_entities", [])
        for obj in list(session.new) + list(session.dirty):
            if inspect(obj).mapper.local_table.name not in _INFRASTRUCTURE and obj not in changed:
                changed.append(obj)
        from app.services.edge_operations import _GENERATED_FIELDS
        updates = session.info.setdefault("edge_generated_updates", {})
        for obj in list(session.dirty):
            state = inspect(obj)
            if state.mapper.local_table.name in _INFRASTRUCTURE or not state.dict.get("id"):
                continue
            fields = {name: state.dict.get(name) for name in _GENERATED_FIELDS
                      if name in state.attrs and state.attrs[name].history.has_changes()}
            if fields:
                key = (state.mapper.local_table.name, str(obj.id))
                updates.setdefault(key, {}).update(fields)
    for obj in list(session.new):
        table = inspect(obj).mapper.local_table.name
        if (table in _INFRASTRUCTURE and table != "audit_events") or not hasattr(obj, "id"):
            continue
        if replay:
            assigned = replay["allocated"].get(table, [])
            index = replay["positions"].get(table, 0)
            if index >= len(assigned):
                raise ValueError(f"server replay created an unexpected {table} record")
            entry = assigned[index]
            replay["positions"][table] = index + 1
            old_id = getattr(obj, "id", None)
            new_id = uuid.UUID(entry["id"])
            if old_id and old_id != new_id:
                replay["id_map"][old_id] = new_id
            obj.id = new_id
            for name, value in entry.get("generated", {}).items():
                column = inspect(obj).mapper.columns.get(name)
                if column is not None:
                    from app.services.edge_operations import column_value
                    previous = getattr(obj, name, None)
                    restored = column_value(column, value)
                    if isinstance(previous, uuid.UUID) and isinstance(restored, uuid.UUID) and previous != restored:
                        replay["id_map"][previous] = restored
                    setattr(obj, name, restored)
        else:
            if getattr(obj, "id", None) is None:
                obj.id = uuid.uuid4()
            if obj not in records:
                records.append(obj)
    if replay and replay["id_map"]:
        text_ids = {str(old):str(new) for old,new in replay["id_map"].items()}
        def remap_json(value):
            if isinstance(value,str):return text_ids.get(value,value)
            if isinstance(value,list):return [remap_json(item) for item in value]
            if isinstance(value,dict):return {key:remap_json(item) for key,item in value.items()}
            return value
        for obj in list(session.new) + list(session.dirty):
            for column in inspect(obj).mapper.columns:
                value = inspect(obj).dict.get(column.key)
                if isinstance(value, uuid.UUID) and value in replay["id_map"]:
                    setattr(obj, column.key, replay["id_map"][value])
                elif column.key == "entity_id" and value in text_ids:
                    setattr(obj, column.key, text_ids[value])
                elif isinstance(column.type,JSON) and value is not None:
                    setattr(obj,column.key,remap_json(value))
    if capture and any(inspect(obj).mapper.local_table.name not in _INFRASTRUCTURE - {"audit_events"}
                       for obj in list(session.new) + list(session.dirty) + list(session.deleted)):
        session.info["edge_has_writes"] = True


@event.listens_for(Session, "do_orm_execute")
def track_bulk_store_writes(state):
    if state.session.info.get("edge_request") and (state.is_update or state.is_delete or state.is_insert):
        state.session.info["edge_has_writes"] = True


class StoreSession(AsyncSession):
    async def commit(self):
        if self.info.get("edge_replay"):
            # The cloud exchange commits the business write and acknowledgement
            # together. An endpoint cannot commit ahead of that acknowledgement.
            await self.flush()
            return
        if self.info.get("edge_request"):
            await self.flush()
            if self.info.get("edge_has_writes"):
                if self.info.get("edge_recorded"):
                    raise ValueError("a store mutation must use one atomic commit")
                from app.services.edge_operations import record_operation
                await record_operation(self)
        await super().commit()
        if self.info.get("edge_request"):
            self.info["edge_recorded"] = True
            self.info["edge_has_writes"] = False

