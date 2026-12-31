import { Kafka } from "kafkajs";
import { database, serve, assert, fail, requireInternal, id, txn } from "./runtime.mjs";

const db = database("analytics");
db.exec(
  "CREATE TABLE IF NOT EXISTS traffic(service TEXT, status INTEGER, n INTEGER, PRIMARY KEY(service,status))",
);
db.exec("CREATE TABLE IF NOT EXISTS activity(id TEXT PRIMARY KEY, timestamp TEXT, client_ip TEXT, browser TEXT, method TEXT, endpoint TEXT, service TEXT, status INTEGER)");
db.exec("CREATE TABLE IF NOT EXISTS read_model(service TEXT, id TEXT, body TEXT, PRIMARY KEY(service,id))");
if (process.env.KAFKA_BROKERS) {
 const consumer=new Kafka({clientId:"analytics",brokers:process.env.KAFKA_BROKERS.split(",")}).consumer({groupId:"msoa-read-model"});
 (async()=>{await consumer.connect();await consumer.subscribe({topic:"msoa.events",fromBeginning:true});await consumer.run({eachMessage:async({message})=>{const e=JSON.parse(message.value.toString());db.prepare("INSERT INTO read_model VALUES(?,?,?) ON CONFLICT(service,id) DO UPDATE SET body=excluded.body").run(e.service,e.id,JSON.stringify(e));}});})().catch(console.error);
}
const increment = db.prepare(
  "INSERT INTO traffic VALUES(?,?,1) ON CONFLICT(service,status) DO UPDATE SET n=n+1",
);

serve("analytics", (req, url, body) => {
  if (req.method === "POST" && url.pathname === "/internal/analytics/record") {
    requireInternal(req);
    assert(req.peer === "gateway", "Gateway only", 403);
    assert(typeof body.service === "string" && Number.isInteger(body.status));
    txn(db,()=>{
      increment.run(body.service,body.status);
      db.prepare("INSERT INTO activity VALUES(?,?,?,?,?,?,?,?)").run(id(),String(body.timestamp||new Date().toISOString()).slice(0,64),String(body.clientIp||"").slice(0,128),String(body.browser||"").slice(0,512),String(body.method||"").slice(0,16),String(body.endpoint||"").slice(0,512),body.service,body.status);
    });
    return { recorded: true };
  }
  if(req.method==="GET"&&url.pathname==="/api/analytics/activity"){
    assert(req.user?.role==="ADMIN","Administrator required",403);
    return {activity:db.prepare("SELECT * FROM activity ORDER BY timestamp DESC LIMIT 200").all()};
  }
  if (req.method === "GET" && url.pathname === "/api/analytics/summary") {
    assert(req.user?.role === "ADMIN", "Administrator required", 403);
    const counts = db
      .prepare("SELECT service,status,n FROM traffic ORDER BY service,status")
      .all();
    const projection=db.prepare("SELECT body FROM read_model").all().map(r=>JSON.parse(r.body));
    return { projection, requests: counts.reduce((n, row) => n + row.n, 0), counts };
  }
  fail(404, "Unknown route");
});
