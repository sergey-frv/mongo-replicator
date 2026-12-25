// Copies the schema of the source database to the empty rehearsal target: collections with
// their options, indexes, views. Data is not read. The result is checked by
// mongo-replicator verify --schema-only.
// Run with mongosh from the host:
//   SRC_URI=... DST_URI=... DB=<source database> DST_DB=<target database> mongosh --nodb --quiet copy-schema.js
// DST_DB defaults to DB. If a URI has a user without a password, the script asks for the password.
// The target must be empty: if DST_DB already has collections, the script does nothing.

// reserved collection of the replicator (internal/replicator: ckptColl)
const ckptColl = '_replicator_checkpoint';

function env(name, def) {
  const v = process.env[name] || def;
  if (!v) {
    print(`set ${name}`);
    quit(2);
  }
  return v;
}

// withPassword inserts a password from the terminal into the URI if it has a user but no password.
function withPassword(side, uri) {
  const m = uri.match(/^(mongodb(?:\+srv)?:\/\/)([^@/]+)@(.*)$/);
  if (!m || m[2].includes(':')) {
    return uri;
  }
  print(`password for the ${side} (${decodeURIComponent(m[2])}):`);
  return `${m[1]}${m[2]}:${encodeURIComponent(passwordPrompt())}@${m[3]}`;
}

// withoutCollationVersion removes version from the collation: the server sets it (the ICU
// version), and a target with another ICU version would reject it
function withoutCollationVersion(doc) {
  if (doc.collation) {
    delete doc.collation.version;
  }
  return doc;
}

// fail prints where the copy stopped and exits: what was created before that
// stays on the target, which must be cleaned before a retry.
function fail(what, e) {
  print(`error: ${what}: ${e.message}`);
  print('schema copy stopped; what was created above stays on the target: drop the target database before a retry');
  quit(1);
}

const dbName = env('DB');
const dstName = env('DST_DB', dbName);
const src = new Mongo(withPassword('source', env('SRC_URI'))).getDB(dbName);
const dst = new Mongo(withPassword('target', env('DST_URI'))).getDB(dstName);

const existing = dst.getCollectionInfos({}, { nameOnly: true }).map((c) => c.name);
if (existing.length > 0) {
  print(`target ${dstName} is not empty (${existing.join(', ')}): the schema is copied only to an empty database`);
  quit(1);
}

const infos = src
  .getCollectionInfos()
  .filter((c) => !c.name.startsWith('system.') && c.name !== ckptColl)
  .sort((a, b) => (a.name < b.name ? -1 : 1));
const unknown = infos.filter((c) => c.type !== 'collection' && c.type !== 'view');
if (unknown.length > 0) {
  print(`unknown type: ${unknown.map((c) => `${c.name} (${c.type})`).join(', ')}`);
  quit(1);
}
const colls = infos.filter((c) => c.type === 'collection');
let views = infos.filter((c) => c.type === 'view');

// 1. collections with the options from listCollections as is
for (const c of colls) {
  const opts = withoutCollationVersion(c.options);
  try {
    dst.createCollection(c.name, opts);
  } catch (e) {
    fail(`collection ${c.name}`, e);
  }
  print(`collection ${c.name} ${EJSON.stringify(opts)}`);
}

// 2. indexes with all specification fields except v and ns; _id_ was created with the collection
for (const c of colls) {
  const specs = src
    .getCollection(c.name)
    .getIndexes()
    .filter((ix) => ix.name !== '_id_')
    .map((ix) => {
      delete ix.v;
      delete ix.ns;
      return withoutCollationVersion(ix);
    });
  if (specs.length === 0) {
    continue;
  }
  try {
    const res = dst.runCommand({ createIndexes: c.name, indexes: specs });
    if (!res.ok) {
      throw new Error(res.errmsg);
    }
  } catch (e) {
    fail(`indexes of ${c.name}`, e);
  }
  for (const ix of specs) {
    print(`index ${c.name}.${ix.name} ${EJSON.stringify(ix)}`);
  }
}

// 3. views: a view on another view is created after it
while (views.length > 0) {
  const pending = new Set(views.map((v) => v.name));
  const ready = views.filter((v) => !pending.has(v.options.viewOn));
  if (ready.length === 0) {
    print(`views refer to each other in a cycle: ${[...pending].join(', ')}`);
    quit(1);
  }
  for (const v of ready) {
    const opts = withoutCollationVersion(v.options);
    try {
      dst.createCollection(v.name, opts);
    } catch (e) {
      fail(`view ${v.name}`, e);
    }
    print(`view ${v.name} ${EJSON.stringify(opts)}`);
  }
  views = views.filter((v) => !ready.includes(v));
}

print(`schema of ${dbName} copied to ${dstName}: collections ${colls.length}, views ${infos.length - colls.length}`);
