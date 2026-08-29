from pymongo import MongoClient

d = MongoClient()["midterm_data_pipeline"]
print("=== الحالة الحالية لقاعدة البيانات ===")
orders_raw_count = d.orders_raw.count_documents({})
orders_validated_count = d.orders_validated.count_documents({})
orders_quarantine_count = d.orders_quarantine.count_documents({})

print(f"orders_raw       : {orders_raw_count}")
print(f"orders_validated : {orders_validated_count}")
print(f"orders_quarantine: {orders_quarantine_count}")

print("\n=== معرفات التشغيل (run_id) الموجودة في orders_raw ===")
for x in d.orders_raw.aggregate([
    {"$group": {"_id": "$run_id", "n": {"$sum": 1}}},
    {"$sort": {"n": -1}}
]):
    print(f"  {x['_id']} : {x['n']} سجل")