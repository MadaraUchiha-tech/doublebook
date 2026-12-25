// A coupon that works once. /claim has a race. /claim-safely doesn't.
import http from "node:http";
import pg from "pg";

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 5 });

await pool.query(`
  DROP TABLE IF EXISTS claims, coupons;
  CREATE TABLE coupons (code text PRIMARY KEY, uses_left int NOT NULL);
  CREATE TABLE claims (id serial PRIMARY KEY, code text NOT NULL REFERENCES coupons, email text NOT NULL,
                       claimed_at timestamptz NOT NULL DEFAULT now());
  INSERT INTO coupons VALUES ('WELCOME', 1);
`);

async function claim(code, email, lock) {
  const db = await pool.connect();
  try {
    await db.query("BEGIN");
    const { rows } = await db.query(`SELECT uses_left FROM coupons WHERE code = $1 ${lock}`, [code]);
    if (!rows.length || rows[0].uses_left < 1) {
      await db.query("ROLLBACK");
      return [409, { error: "this coupon is used up" }];
    }
    await db.query("INSERT INTO claims (code, email) VALUES ($1, $2)", [code, email]);
    await db.query("UPDATE coupons SET uses_left = $1 WHERE code = $2", [rows[0].uses_left - 1, code]);
    await db.query("COMMIT");
    return [200, { ok: true }];
  } finally {
    db.release();
  }
}

http
  .createServer(async (request, response) => {
    let body = "";
    for await (const chunk of request) body += chunk;
    let answer = [200, { ok: true }];
    if (request.method === "POST") {
      const { code, email } = JSON.parse(body);
      answer = await claim(code, email, request.url === "/claim-safely" ? "FOR UPDATE" : "");
    }
    response.writeHead(answer[0], { "Content-Type": "application/json" });
    response.end(JSON.stringify(answer[1]));
  })
  .listen(process.env.PORT ?? 8080, "127.0.0.1");
