import duckdb, sys
db = duckdb.connect(sys.argv[1], read_only=True)
for q in sys.argv[2:]:
    print("--", q)
    try:
        for r in db.execute(q).fetchall(): print(r)
    except Exception as e: print("ERR", e)
