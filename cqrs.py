#!/usr/bin/env python3
"""CQRS Engine - Separate command and query models with event sourcing."""
import sys, time, json
from collections import defaultdict

class Event:
    def __init__(self, kind, data, ts=None):
        self.kind = kind; self.data = data; self.ts = ts or time.time()
    def __repr__(self): return f"Event({self.kind}, {self.data})"

class CommandBus:
    def __init__(self): self.handlers = {}
    def register(self, cmd, handler): self.handlers[cmd] = handler
    def dispatch(self, cmd, data):
        if cmd not in self.handlers: raise ValueError(f"No handler for {cmd}")
        return self.handlers[cmd](data)

class QueryBus:
    def __init__(self): self.handlers = {}
    def register(self, query, handler): self.handlers[query] = handler
    def ask(self, query, params=None):
        if query not in self.handlers: raise ValueError(f"No handler for {query}")
        return self.handlers[query](params or {})

class EventStore:
    def __init__(self): self.events = []; self.projections = defaultdict(dict)
    def append(self, event): self.events.append(event)
    def replay(self, projector):
        for e in self.events: projector(e)

def main():
    store = EventStore(); cmds = CommandBus(); queries = QueryBus()
    users = {}
    def create_user(data):
        e = Event("UserCreated", data); store.append(e)
        users[data["id"]] = data; return e
    def update_email(data):
        e = Event("EmailUpdated", data); store.append(e)
        if data["id"] in users: users[data["id"]]["email"] = data["email"]
        return e
    cmds.register("CreateUser", create_user)
    cmds.register("UpdateEmail", update_email)
    queries.register("GetUser", lambda p: users.get(p.get("id")))
    queries.register("ListUsers", lambda p: list(users.values()))
    print("=== CQRS Engine ===\n")
    cmds.dispatch("CreateUser", {"id": "1", "name": "Alice", "email": "alice@example.com"})
    cmds.dispatch("CreateUser", {"id": "2", "name": "Bob", "email": "bob@example.com"})
    cmds.dispatch("UpdateEmail", {"id": "1", "email": "alice@new.com"})
    print(f"Events: {len(store.events)}")
    for e in store.events: print(f"  {e}")
    print(f"\nQuery GetUser(1): {queries.ask('GetUser', {'id': '1'})}")
    print(f"Query ListUsers: {queries.ask('ListUsers')}")

if __name__ == "__main__":
    main()
