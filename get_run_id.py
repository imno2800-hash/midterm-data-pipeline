from pymongo import MongoClient

db = MongoClient()["midterm_data_pipeline"]
results = list(db.orders_raw.aggregate([
    {"$group": {"_id": "$run_id", "n": {"$sum": 1}}},
    {"$sort": {"n": -1}},
    {"$limit": 3}
]))
print("\n=== Run IDs المتاحة ===")
for r in results:
    print(f"  run_id = {r['_id']!r}   ({r['n']} سجل)")
print()
if results:
    print("انسخ أول قيمة run_id أعلاه لاستخدامها في أمر الجودة.")