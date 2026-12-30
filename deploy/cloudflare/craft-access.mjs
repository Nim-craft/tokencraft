// Only the named service binding constructs these requests. Never forward caller headers,
// account IDs, URLs, cookies, or OAuth bearer tokens across the product boundary.
export const proofHeader = "x-tokencraft-delegation";

export async function bridgeKey(env) {
  if (!env.SESSION_SECRET) throw new Error("Missing gateway secret");
  const utf8 = new TextEncoder();
  const key = await crypto.subtle.importKey("raw", utf8.encode(env.SESSION_SECRET),
    {name: "HMAC", hash: "SHA-256"}, false, ["sign"]);
  const bytes = await crypto.subtle.sign("HMAC", key, utf8.encode("tokencraft/private-craft-access/v1"));
  return Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
}

function subject(id) {
  if (typeof id !== "string" || !/^usr_[0-7][0-9a-hjkmnp-tv-z]{25}$/.test(id)) return null;
  let value = 0n;
  for (const c of id.slice(4)) {
    const digit = "0123456789abcdefghjkmnpqrstvwxyz".indexOf(c);
    if (digit < 0) return null;
    value = value * 32n + BigInt(digit);
  }
  const hex = value.toString(16).padStart(32, "0");
  return [hex.slice(0,8), hex.slice(8,12), hex.slice(12,16), hex.slice(16,20), hex.slice(20)].join("-");
}

export async function craftRequest(env, request) {
  const url = new URL(request.url);
  const user = subject(request.headers.get("x-craft-user"));
  const project = request.headers.get("x-craft-project") ?? "";
  if (!user || (project && !/^proj_[a-z0-9]{26}$/.test(project)) || url.origin !== "https://tokencraft.internal") {
    return null;
  }
  const path = url.pathname;
  const usage = path === "/v1/usage" && url.search === "?group_by=day";
  const status = /^\/v1\/(images|videos)\/[A-Za-z0-9_-]{1,192}$/.test(path);
  const artifact = /^\/v1\/requests\/[A-Za-z0-9_-]{1,192}\/artifacts\/[0-9]{1,10}$/.test(path);
  const media = path === "/v1/images" || path === "/v1/videos";
  const headers = new Headers();
  let body;
  if (request.method === "POST" && media && !url.search && project && env.TOKENCRAFT_CRAFT_MCP_SPEND === "true") {
    const input = await request.json();
    const replay = request.headers.get("idempotency-key");
    if (!input || !Number.isSafeInteger(input.max_total_usd_nanos) || input.max_total_usd_nanos <= 0) return null;
    if (input.dry_run !== true) {
      if (!/^[a-f0-9-]{36}$/.test(replay ?? "") || !input.quote_id) return null;
      headers.set("Idempotency-Key", replay);
    }
    body = JSON.stringify(input);
    headers.set("Content-Type", "application/json");
  } else if (request.method !== "GET" || !(usage || (project && !url.search && (status || artifact)))) {
    return null;
  }
  const permission = usage ? "usage" : media ? "submit" : "read";
  const claim = [user, project, permission, Math.floor(Date.now()/1000)].join(".");
  const utf8 = new TextEncoder();
  const key = await crypto.subtle.importKey("raw", utf8.encode(await bridgeKey(env)),
    {name:"HMAC", hash:"SHA-256"}, false, ["sign"]);
  const tag = await crypto.subtle.sign("HMAC", key, utf8.encode(claim));
  headers.set(proofHeader, claim + "." + btoa(String.fromCharCode(...new Uint8Array(tag))));
  return new Request(env.CONSOLE_ORIGIN + path + url.search, {method: request.method, body, headers, redirect: "manual"});
}
