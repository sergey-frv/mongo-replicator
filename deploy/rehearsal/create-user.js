// Creates the user repl on the rehearsal target, with readWrite only on the database DST_DB:
// the rehearsal confirms that these permissions are enough for the replicator and verify.
// Run with mongosh from the host, as root (mongosh asks for the root password, the script for the repl password):
//   DST_DB=<target database> mongosh "mongodb://root@127.0.0.1:27117/admin?directConnection=true" create-user.js
// URI for the replicator and verify: mongodb://repl@127.0.0.1:27117/?directConnection=true
const user = 'repl';

const dstDB = process.env.DST_DB;
if (!dstDB) {
  print('set DST_DB: the target database that the replicator writes to');
  quit(2);
}

const admin = db.getSiblingDB('admin');
if (admin.getUser(user)) {
  print(`user ${user} already exists; to recreate it, run db.getSiblingDB('admin').dropUser('${user}') and start the script again`);
  quit(1);
}

print(`password for the new user ${user}:`);
admin.createUser({ user, pwd: passwordPrompt(), roles: [{ role: 'readWrite', db: dstDB }] });
print(`user ${user} created: readWrite on ${dstDB}`);
