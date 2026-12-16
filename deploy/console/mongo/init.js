db = db.getSiblingDB("app");
db.users.createIndex({ id: 1 }, { unique: true });
const docs = [];
for (let i = 1; i <= 400; i += 1) {
  docs.push({ id: NumberLong(i), name: "user-" + i });
}
db.users.insertMany(docs);
