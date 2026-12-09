from baid import Client, StaleWriteError

# BAID_URL and BAID_API_KEY come from the environment.
with Client() as baid, baid.session("planner") as planner, baid.session("writer") as writer:
    # Both agents read what the team knows about Acme.
    planner.recall("Acme", entity_ids=["acme"])
    writer.recall("Acme", entity_ids=["acme"])

    # The planner writes first; the writer then writes from its old read: a lost update.
    planner.remember("Acme renews on 1 March.", entities=["acme"])
    try:
        written = writer.remember("Acme renews on 1 May.", entities=["acme"])
    except StaleWriteError as refused:  # guard = protect: refused, nothing was written
        print("refused:", refused.entities, "changed since the writer read them")
        now = writer.recall("Acme", entity_ids=refused.entities)
        print("the writer reads again:", [item.text for item in now.items])
    else:  # guard = shadow: written, and reported
        print("written, but stale:", [s.entity for s in written.stale_writes])
