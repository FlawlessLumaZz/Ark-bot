// asa_query_bridge.js
// Node bridge: queries ASA Official session list using asa-query.
// Commands:
//   node asa_query_bridge.js server <number>
//   node asa_query_bridge.js totals

const AsaQuery = require("asa-query");

function out(obj) {
  process.stdout.write(JSON.stringify(obj));
}

function pickBestSession(sessions, number) {
  const num = String(number);
  const end = new RegExp(num + "$");

  // server name keys we may see
  const nameOf = (s) =>
    (s?.attributes?.SESSIONNAME_s ||
      s?.attributes?.CUSTOMSERVERNAME_s ||
      s?.attributes?.SESSIONNAMEUPPER_s ||
      s?.attributes?.SEARCHKEYWORDS_s ||
      "").toString();

  const exact = sessions.filter((s) => end.test(nameOf(s)));
  if (exact.length) return exact[0];

  const contains = sessions.filter((s) => nameOf(s).includes(num));
  if (contains.length) return contains[0];

  return sessions[0] || null;
}

async function main() {
  const mode = process.argv[2];

  const q = new AsaQuery();

  if (mode === "server") {
    const number = process.argv[3];
    if (!number) return out({ ok: false, error: "missing server number" });

    const res = await q.official().serverNameContains(String(number)).exec();
    const sessions = res?.sessions || [];
    if (!sessions.length) return out({ ok: false, error: "no sessions found" });

    const picked = pickBestSession(sessions, number);
    if (!picked) return out({ ok: false, error: "no match" });

    return out({
      ok: true,
      number: String(number),
      session: picked,
      count: res?.count ?? sessions.length,
      lastUpdated: picked?.lastUpdated || null,
    });
  }

  if (mode === "totals") {
    const res = await q.official().exec();
    const sessions = res?.sessions || [];

    let pvp = 0;
    let pve = 0;

    for (const s of sessions) {
      const isPve = !!(s?.attributes?.SESSIONISPVE_l);
      const players = Number(s?.totalPlayers ?? s?.publicPlayers ?? 0) || 0;
      if (isPve) pve += players;
      else pvp += players;
    }

    return out({
      ok: true,
      totalServers: sessions.length,
      pvpOnline: pvp,
      pveOnline: pve,
    });
  }

  return out({ ok: false, error: "unknown mode" });
}

main().catch((e) => out({ ok: false, error: String(e?.message || e) }));