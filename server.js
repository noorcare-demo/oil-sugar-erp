"use strict";
var __getOwnPropNames = Object.getOwnPropertyNames;
var __commonJS = (cb, mod) => function __require() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
};

// lib/db.js
var require_db = __commonJS({
  "lib/db.js"(exports2, module2) {
    "use strict";
    var fs2 = require("fs");
    var path2 = require("path");
    var crypto2 = require("crypto");
    var zlib = require("zlib");
    var DATA_DIR = process.env.DATA_DIR || path2.join(__dirname, "..", "data");
    var DB_FILE = path2.join(DATA_DIR, "db.json");
    var BACKUP_DIR = path2.join(DATA_DIR, "backups");
    var DATABASE_URL = process.env.DATABASE_URL || "";
    var doc = null;
    var timer = null;
    var pool = null;
    var writing = Promise.resolve();
    var ready = false;
    var nowISO = () => (/* @__PURE__ */ new Date()).toISOString();
    var round2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
    var round3 = (n) => Math.round((Number(n) || 0) * 1e3) / 1e3;
    function defaults() {
      return {
        version: 1,
        createdAt: nowISO(),
        settings: {
          companyName: "",
          companyPhone: "",
          companyAddress: "",
          currency: "\u062C.\u0645",
          costingMethod: "wavg",
          allowNegativeStock: false,
          lowStockDefault: 5,
          invoiceNote: "\u0634\u0643\u0631\u0627\u064B \u0644\u062A\u0639\u0627\u0645\u0644\u0643\u0645 \u0645\u0639\u0646\u0627",
          backupKeep: 40,
          lastBackupAt: null,
          setupDone: false,
          payrollDay: 28,
          prefixes: { purchase: "PUR", sale: "SAL", production: "PRD", receipt: "RCV", payment: "PAY", expense: "EXP", adjust: "ADJ", return: "RET", payroll: "WGS", pret: "PRT" }
        },
        auth: { salt: null, hash: null },
        counters: {},
        items: [],
        suppliers: [],
        customers: [],
        purchases: [],
        purchaseReturns: [],
        sales: [],
        saleReturns: [],
        payments: [],
        recipes: [],
        production: [],
        adjustments: [],
        expenses: [],
        treasury: [],
        employees: [],
        attendance: [],
        payrolls: [],
        partners: [],
        partnerMoves: [],
        distributions: [],
        followups: [],
        movements: [],
        audit: []
      };
    }
    function migrate(d2) {
      const base = defaults();
      for (const k of Object.keys(base)) if (d2[k] === void 0) d2[k] = base[k];
      for (const k of Object.keys(base.settings)) if (d2.settings[k] === void 0) d2.settings[k] = base.settings[k];
      return d2;
    }
    async function init() {
      if (DATABASE_URL) {
        const { Pool } = require("pg");
        pool = new Pool({
          connectionString: DATABASE_URL,
          ssl: DATABASE_URL.includes("sslmode=require") ? { rejectUnauthorized: false } : void 0,
          max: 4
        });
        await pool.query(`CREATE TABLE IF NOT EXISTS erp_state (
      id integer PRIMARY KEY,
      doc jsonb NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now()
    )`);
        await pool.query(`CREATE TABLE IF NOT EXISTS erp_backups (
      id serial PRIMARY KEY,
      created_at timestamptz NOT NULL DEFAULT now(),
      tag text,
      doc jsonb NOT NULL
    )`);
        await pool.query(`CREATE TABLE IF NOT EXISTS erp_state_gz (
      id integer PRIMARY KEY,
      data bytea NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now()
    )`);
        const gzRow = await pool.query("SELECT data FROM erp_state_gz WHERE id = 1");
        if (gzRow.rows.length) {
          doc = migrate(JSON.parse(zlib.gunzipSync(gzRow.rows[0].data).toString("utf8")));
        } else {
          const r = await pool.query("SELECT doc FROM erp_state WHERE id = 1");
          if (r.rows.length) {
            doc = migrate(r.rows[0].doc);
          } else {
            doc = defaults();
            await pool.query("INSERT INTO erp_state (id, doc) VALUES (1, $1)", [JSON.stringify(doc)]);
          }
          await pool.query(
            "INSERT INTO erp_state_gz (id, data) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET data = $1, updated_at = now()",
            [zlib.gzipSync(Buffer.from(JSON.stringify(doc)), { level: 1 })]
          );
        }
      } else {
        if (!fs2.existsSync(DATA_DIR)) fs2.mkdirSync(DATA_DIR, { recursive: true });
        if (fs2.existsSync(DB_FILE)) {
          try {
            doc = migrate(JSON.parse(fs2.readFileSync(DB_FILE, "utf8")));
          } catch (e) {
            try {
              fs2.copyFileSync(DB_FILE, DB_FILE + ".corrupt-" + Date.now());
            } catch (_) {
            }
            doc = defaults();
            saveNowFile();
          }
        } else {
          doc = defaults();
          saveNowFile();
        }
      }
      ready = true;
      return doc;
    }
    function saveNowFile() {
      const tmp = DB_FILE + ".tmp";
      const fd = fs2.openSync(tmp, "w");
      try {
        fs2.writeSync(fd, JSON.stringify(doc));
        fs2.fsyncSync(fd);
      } finally {
        fs2.closeSync(fd);
      }
      fs2.renameSync(tmp, DB_FILE);
    }
    function persist() {
      if (!doc) return Promise.resolve();
      if (!pool) {
        try {
          saveNowFile();
        } catch (e) {
          console.error("save failed", e.message);
        }
        return Promise.resolve();
      }
      const snapshot = JSON.stringify(doc);
      const packed = zlib.gzipSync(Buffer.from(snapshot), { level: 1 });
      writing = writing.then(() => pool.query("INSERT INTO erp_state_gz (id, data, updated_at) VALUES (1, $1, now()) ON CONFLICT (id) DO UPDATE SET data = $1, updated_at = now()", [packed])).catch(async (e) => {
        console.error("compressed save failed, falling back to jsonb", e.message);
        try {
          await pool.query("UPDATE erp_state SET doc = $1, updated_at = now() WHERE id = 1", [snapshot]);
        } catch (e2) {
          console.error("db save failed", e2.message);
        }
      });
      return writing;
    }
    function load() {
      if (!doc) throw new Error("\u0642\u0627\u0639\u062F\u0629 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0644\u0645 \u062A\u064F\u0647\u064A\u0623 \u0628\u0639\u062F");
      return doc;
    }
    function save() {
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => {
        timer = null;
        persist();
      }, 120);
    }
    function flush() {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      return persist();
    }
    function newId() {
      return crypto2.randomBytes(8).toString("hex");
    }
    function nextNumber(kind) {
      const d2 = load();
      const p = d2.settings.prefixes && d2.settings.prefixes[kind] || kind.toUpperCase();
      const y = (/* @__PURE__ */ new Date()).getFullYear();
      const key = kind + ":" + y;
      d2.counters[key] = (d2.counters[key] || 0) + 1;
      return `${p}-${y}-${String(d2.counters[key]).padStart(4, "0")}`;
    }
    function hashPassword(password, salt) {
      salt = salt || crypto2.randomBytes(16).toString("hex");
      const hash = crypto2.scryptSync(String(password), salt, 32).toString("hex");
      return { salt, hash };
    }
    function checkPassword(password) {
      const d2 = load();
      if (!d2.auth || !d2.auth.salt) return false;
      const h = crypto2.scryptSync(String(password), d2.auth.salt, 32).toString("hex");
      try {
        return crypto2.timingSafeEqual(Buffer.from(h, "hex"), Buffer.from(d2.auth.hash, "hex"));
      } catch (e) {
        return false;
      }
    }
    function audit(action, details) {
      const d2 = load();
      d2.audit.unshift({ id: newId(), ts: nowISO(), action, details: details || "" });
      if (d2.audit.length > 5e3) d2.audit.length = 5e3;
    }
    async function backup(tag) {
      const d2 = load();
      await flush();
      const stamp = nowISO().slice(0, 16).replace("T", " ");
      if (pool) {
        await pool.query("INSERT INTO erp_backups (tag, doc) VALUES ($1, $2)", [tag || "manual", JSON.stringify(d2)]);
        const keep = Math.max(5, Number(d2.settings.backupKeep) || 40);
        await pool.query(`DELETE FROM erp_backups WHERE id NOT IN (SELECT id FROM erp_backups ORDER BY created_at DESC LIMIT $1)`, [keep]);
        d2.settings.lastBackupAt = nowISO();
        await flush();
        return [{ id: "db", name: "\u0646\u0633\u062E\u0629 \u062F\u0627\u062E\u0644 \u0642\u0627\u0639\u062F\u0629 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A" }];
      }
      if (!fs2.existsSync(BACKUP_DIR)) fs2.mkdirSync(BACKUP_DIR, { recursive: true });
      const name = `backup-${stamp.replace(/[: ]/g, "-")}${tag ? "-" + tag : ""}.json`;
      const target = path2.join(BACKUP_DIR, name);
      fs2.copyFileSync(DB_FILE, target);
      d2.settings.lastBackupAt = nowISO();
      await flush();
      return [{ id: target, name }];
    }
    async function listBackups() {
      const d2 = load();
      if (pool) {
        const r = await pool.query("SELECT id, created_at, tag, pg_column_size(doc) AS size FROM erp_backups ORDER BY created_at DESC LIMIT 50");
        return {
          mode: "db",
          lastBackupAt: d2.settings.lastBackupAt,
          files: r.rows.map((x) => ({ id: String(x.id), name: `${x.tag || "\u0646\u0633\u062E\u0629"} \u2014 ${new Date(x.created_at).toISOString().slice(0, 16).replace("T", " ")}`, size: x.size, mtime: new Date(x.created_at).toISOString() }))
        };
      }
      let files = [];
      try {
        files = fs2.readdirSync(BACKUP_DIR).filter((f) => f.endsWith(".json")).sort().reverse().map((f) => {
          const full = path2.join(BACKUP_DIR, f);
          const s = fs2.statSync(full);
          return { id: full, name: f, size: s.size, mtime: s.mtime.toISOString() };
        });
      } catch (e) {
      }
      return { mode: "file", lastBackupAt: d2.settings.lastBackupAt, files };
    }
    async function restoreFrom({ id, content }) {
      let parsed;
      if (content) {
        parsed = JSON.parse(Buffer.from(content, "base64").toString("utf8"));
      } else if (id && pool && /^\d+$/.test(String(id))) {
        const r = await pool.query("SELECT doc FROM erp_backups WHERE id = $1", [Number(id)]);
        if (!r.rows.length) throw new Error("\u0627\u0644\u0646\u0633\u062E\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
        parsed = r.rows[0].doc;
      } else if (id) {
        parsed = JSON.parse(fs2.readFileSync(id, "utf8"));
      } else throw new Error("\u0627\u062E\u062A\u0631 \u0646\u0633\u062E\u0629 \u0644\u0644\u0627\u0633\u062A\u0639\u0627\u062F\u0629");
      if (!parsed || !Array.isArray(parsed.items)) throw new Error("\u0645\u0644\u0641 \u0627\u0644\u0646\u0633\u062E\u0629 \u0627\u0644\u0627\u062D\u062A\u064A\u0627\u0637\u064A\u0629 \u063A\u064A\u0631 \u0635\u0627\u0644\u062D");
      doc = migrate(parsed);
      await persist();
      return doc;
    }
    module2.exports = {
      init,
      load,
      save,
      flush,
      newId,
      nextNumber,
      hashPassword,
      checkPassword,
      audit,
      backup,
      listBackups,
      restoreFrom,
      round2,
      round3,
      DATA_DIR,
      DB_FILE,
      BACKUP_DIR,
      isDb: () => !!pool
    };
  }
});

// lib/stock.js
var require_stock = __commonJS({
  "lib/stock.js"(exports2, module2) {
    "use strict";
    var dbm2 = require_db();
    var r2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
    var r3 = (n) => Math.round((Number(n) || 0) * 1e3) / 1e3;
    function doc() {
      return dbm2.load();
    }
    function findItem(id) {
      const d2 = doc();
      const it = d2.items.find((x) => x.id === id);
      if (!it) throw new Error("\u0627\u0644\u0635\u0646\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
      return it;
    }
    function recalc(item) {
      const batches = item.batches || (item.batches = []);
      let qty = 0, value = 0;
      for (const b of batches) {
        const rem = Number(b.remaining) || 0;
        if (rem <= 0) continue;
        qty += rem;
        value += rem * (Number(b.unitPrice) || 0);
      }
      item.qty = r3(qty);
      item.avgCost = qty > 0 ? r2(value / qty) : item.avgCost || 0;
      item.stockValue = r2(value);
      return item;
    }
    function addBatch(item, opts) {
      const qty = Number(opts.qty) || 0;
      if (qty <= 0) throw new Error("\u0627\u0644\u0643\u0645\u064A\u0629 \u064A\u062C\u0628 \u0623\u0646 \u062A\u0643\u0648\u0646 \u0623\u0643\u0628\u0631 \u0645\u0646 \u0635\u0641\u0631");
      const batch = {
        id: dbm2.newId(),
        date: opts.date || (/* @__PURE__ */ new Date()).toISOString(),
        qty: r3(qty),
        remaining: r3(qty),
        unitPrice: r2(opts.unitPrice),
        refType: opts.refType || "",
        refId: opts.refId || "",
        note: opts.note || ""
      };
      item.batches = item.batches || [];
      item.batches.push(batch);
      recalc(item);
      return batch;
    }
    function method() {
      return doc().settings.costingMethod === "fifo" ? "fifo" : "wavg";
    }
    function previewConsume(item, qty) {
      qty = Number(qty) || 0;
      const m = method();
      const batches = (item.batches || []).filter((b) => (Number(b.remaining) || 0) > 0);
      const avg = Number(item.avgCost) || 0;
      let need = qty, cost = 0, shortage = 0;
      const details = [];
      for (const b of batches) {
        if (need <= 0) break;
        const take = Math.min(Number(b.remaining), need);
        details.push({ batchId: b.id, qty: r3(take), unitPrice: b.unitPrice, date: b.date });
        cost += take * Number(b.unitPrice || 0);
        need -= take;
      }
      if (need > 1e-4) {
        shortage = r3(need);
        const last = batches.length ? Number(batches[batches.length - 1].unitPrice) : avg;
        cost += need * last;
        details.push({ batchId: null, qty: r3(need), unitPrice: r2(last), short: true });
        need = 0;
      }
      const unitCost = m === "fifo" ? qty > 0 ? cost / qty : 0 : avg;
      return { unitCost: r2(unitCost), cost: r2(unitCost * qty), shortage, details };
    }
    function consume(item, qty) {
      qty = Number(qty) || 0;
      if (qty <= 0) throw new Error("\u0627\u0644\u0643\u0645\u064A\u0629 \u064A\u062C\u0628 \u0623\u0646 \u062A\u0643\u0648\u0646 \u0623\u0643\u0628\u0631 \u0645\u0646 \u0635\u0641\u0631");
      const p = previewConsume(item, qty);
      const allow = !!doc().settings.allowNegativeStock;
      if (p.shortage > 0 && !allow) {
        throw new Error(`\u0627\u0644\u0631\u0635\u064A\u062F \u063A\u064A\u0631 \u0643\u0627\u0641\u064D \u0641\u064A \xAB${item.name}\xBB. \u0627\u0644\u0645\u0637\u0644\u0648\u0628 ${qty} \u0648\u0627\u0644\u0645\u062A\u0627\u062D ${r3(Number(item.qty) || 0)}`);
      }
      const m = method();
      let need = qty;
      const batches = (item.batches || []).filter((b) => (Number(b.remaining) || 0) > 0);
      for (const b of batches) {
        if (need <= 0) break;
        const take = Math.min(Number(b.remaining), need);
        b.remaining = r3(Number(b.remaining) - take);
        need = r3(need - take);
      }
      if (need > 1e-4) {
        const last = batches.length ? Number(batches[batches.length - 1].unitPrice) : Number(item.avgCost) || 0;
        item.batches.push({ id: dbm2.newId(), date: (/* @__PURE__ */ new Date()).toISOString(), qty: 0, remaining: r3(-need), unitPrice: r2(last), refType: "shortage", refId: "", note: "\u0631\u0635\u064A\u062F \u0633\u0627\u0644\u0628" });
      }
      recalc(item);
      return { unitCost: p.unitCost, cost: r2(p.unitCost * qty), details: p.details, shortage: p.shortage, method: m };
    }
    function movement(opts) {
      const d2 = doc();
      const item = findItem(opts.itemId);
      const mv = {
        id: dbm2.newId(),
        date: opts.date || (/* @__PURE__ */ new Date()).toISOString(),
        itemId: item.id,
        itemName: item.name,
        store: item.kind,
        kind: opts.kind,
        // purchase | production_out | production_in | sale | return | adjust | waste
        qty: r3(opts.qty),
        // signed: + in, - out
        unitCost: r2(opts.unitCost),
        cost: r2(Math.abs(opts.qty) * (Number(opts.unitCost) || 0)),
        balance: r3(item.qty),
        refType: opts.refType || "",
        refId: opts.refId || "",
        refNo: opts.refNo || "",
        note: opts.note || ""
      };
      d2.movements.unshift(mv);
      return mv;
    }
    function stockValue(kind) {
      const d2 = doc();
      return r2(d2.items.filter((i) => !kind || i.kind === kind).reduce((s, i) => s + (Number(i.stockValue) || 0), 0));
    }
    module2.exports = { findItem, recalc, addBatch, previewConsume, consume, movement, stockValue, method, r2, r3 };
  }
});

// lib/biz.js
var require_biz = __commonJS({
  "lib/biz.js"(exports2, module2) {
    "use strict";
    var dbm2 = require_db();
    var st2 = require_stock();
    var r2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
    var r3 = (n) => Math.round((Number(n) || 0) * 1e3) / 1e3;
    var doc = () => dbm2.load();
    function treasury(entry) {
      const d2 = doc();
      const t = {
        id: dbm2.newId(),
        date: entry.date || (/* @__PURE__ */ new Date()).toISOString(),
        dir: entry.dir,
        // in | out
        amount: r2(entry.amount),
        reason: entry.reason,
        party: entry.party || "",
        refType: entry.refType || "",
        refId: entry.refId || "",
        refNo: entry.refNo || "",
        notes: entry.notes || ""
      };
      if (!t.amount) return null;
      d2.treasury.unshift(t);
      return t;
    }
    function treasuryBalance() {
      const d2 = doc();
      return r2(d2.treasury.reduce((s, t) => s + (t.dir === "in" ? t.amount : -t.amount), 0));
    }
    function supplierById(id) {
      return doc().suppliers.find((s) => s.id === id);
    }
    function supplierBalance(id) {
      const d2 = doc();
      const s = supplierById(id);
      if (!s) return 0;
      const bought = d2.purchases.filter((p) => p.supplierId === id).reduce((a, p) => a + p.total, 0);
      const paidOnInvoice = d2.purchases.filter((p) => p.supplierId === id).reduce((a, p) => a + (Number(p.paid) || 0), 0);
      const paid = d2.payments.filter((p) => p.type === "supplier" && p.partyId === id).reduce((a, p) => a + p.amount, 0);
      const returned = (d2.purchaseReturns || []).filter((r) => r.supplierId === id).reduce((a, r) => a + r.total, 0);
      return r2((Number(s.opening) || 0) + bought - paidOnInvoice - paid - returned);
    }
    function savePurchase(input) {
      const d2 = doc();
      const isNew = !input.id;
      let p = isNew ? null : d2.purchases.find((x) => x.id === input.id);
      if (!isNew) throw new Error("\u062A\u0639\u062F\u064A\u0644 \u0641\u0627\u062A\u0648\u0631\u0629 \u0634\u0631\u0627\u0621 \u0645\u0631\u062D\u0651\u0644\u0629 \u063A\u064A\u0631 \u0645\u0633\u0645\u0648\u062D. \u0633\u062C\u0651\u0644 \u0641\u0627\u062A\u0648\u0631\u0629 \u062A\u0635\u062D\u064A\u062D \u0623\u0648 \u0645\u0631\u062A\u062C\u0639\u0627\u064B.");
      const supplier = supplierById(input.supplierId);
      if (!supplier) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0645\u0648\u0631\u062F");
      const lines = (input.lines || []).filter((l) => l.itemId && Number(l.qty) > 0);
      if (!lines.length) throw new Error("\u0623\u0636\u0641 \u0635\u0646\u0641\u0627\u064B \u0648\u0627\u062D\u062F\u0627\u064B \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644");
      const transport = r2(input.transport || 0);
      const loading = r2(input.loading || 0);
      const discount = r2(input.discount || 0);
      const gross = lines.reduce((s, l) => s + r2(Number(l.qty) * Number(l.unitPrice)), 0);
      const extras = r2(transport + loading);
      const total = r2(gross + extras - discount);
      p = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("purchase"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        supplierId: supplier.id,
        supplierName: supplier.name,
        lines: [],
        transport,
        loading,
        discount,
        gross: r2(gross),
        total,
        paid: 0,
        method: input.method || "\u0646\u0642\u062F\u064A",
        dueDate: input.dueDate ? new Date(input.dueDate).toISOString() : null,
        notes: input.notes || "",
        createdAt: (/* @__PURE__ */ new Date()).toISOString()
      };
      const distribute = input.distributeExtras !== false;
      for (const l of lines) {
        const item = st2.findItem(l.itemId);
        if (item.kind !== "raw") throw new Error(`\xAB${item.name}\xBB \u0644\u064A\u0633 \u0645\u0646 \u0623\u0635\u0646\u0627\u0641 \u0627\u0644\u062E\u0627\u0645\u0627\u062A`);
        const lineTotal = r2(Number(l.qty) * Number(l.unitPrice));
        const share = distribute && gross > 0 ? r2(lineTotal / gross * extras) : 0;
        const unitCost = r2((lineTotal + share) / Number(l.qty));
        st2.addBatch(item, {
          qty: l.qty,
          unitPrice: unitCost,
          date: p.date,
          refType: "purchase",
          refId: p.id,
          note: "\u0634\u0631\u0627\u0621 " + p.no
        });
        st2.movement({
          date: p.date,
          itemId: item.id,
          kind: "purchase",
          qty: Number(l.qty),
          unitCost,
          refType: "purchase",
          refId: p.id,
          refNo: p.no,
          note: "\u0634\u0631\u0627\u0621 \u0645\u0646 " + supplier.name
        });
        p.lines.push({
          itemId: item.id,
          itemName: item.name,
          unit: item.unit,
          qty: r3(l.qty),
          unitPrice: r2(l.unitPrice),
          lineTotal,
          extraShare: share,
          unitCost
        });
      }
      const paid = Math.min(r2(input.paid || 0), total);
      p.paid = paid;
      d2.purchases.unshift(p);
      if (paid > 0) {
        treasury({
          date: p.date,
          dir: "out",
          amount: paid,
          reason: "\u062F\u0641\u0639\u0629 \u0645\u0639 \u0641\u0627\u062A\u0648\u0631\u0629 \u0634\u0631\u0627\u0621",
          party: supplier.name,
          refType: "purchase",
          refId: p.id,
          refNo: p.no
        });
      }
      dbm2.audit("purchase.create", p.no + " - " + supplier.name + " - " + total);
      dbm2.save();
      return p;
    }
    function recipeFor(productId, recipeId) {
      const d2 = doc();
      if (recipeId) return d2.recipes.find((r) => r.id === recipeId);
      const list = d2.recipes.filter((r) => r.productId === productId && r.active !== false);
      return list.sort((a, b) => b.version - a.version)[0] || null;
    }
    function saveRecipe(input) {
      const d2 = doc();
      const product = st2.findItem(input.productId);
      if (!product || product.kind !== "finished") throw new Error("\u0627\u062E\u062A\u0631 \u0645\u0646\u062A\u062C\u0627\u064B \u0646\u0647\u0627\u0626\u064A\u0627\u064B");
      const components = (input.components || []).filter((c) => c.itemId && Number(c.qty) > 0);
      if (!components.length) throw new Error("\u0623\u0636\u0641 \u0645\u0643\u0648\u0646\u0627\u064B \u0648\u0627\u062D\u062F\u0627\u064B \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644");
      const prev = d2.recipes.filter((r) => r.productId === product.id);
      const version = prev.reduce((m, r) => Math.max(m, r.version || 1), 0) + 1;
      for (const r of prev) r.active = false;
      const rec = {
        id: dbm2.newId(),
        productId: product.id,
        version,
        name: input.name || `${product.name} - \u0625\u0635\u062F\u0627\u0631 ${version}`,
        baseWeight: r3(input.baseWeight || 0),
        components: components.map((c) => ({ itemId: c.itemId, qty: r3(c.qty) })),
        laborPerUnit: r2(input.laborPerUnit || 0),
        overheadPerUnit: r2(input.overheadPerUnit || 0),
        extraPerUnit: r2(input.extraPerUnit || 0),
        note: input.note || "",
        active: true,
        createdAt: (/* @__PURE__ */ new Date()).toISOString()
      };
      d2.recipes.unshift(rec);
      dbm2.audit("recipe.save", `${product.name} \u0625\u0635\u062F\u0627\u0631 ${version}`);
      dbm2.save();
      return rec;
    }
    function computeProduction(input) {
      const d2 = doc();
      const product = st2.findItem(input.productId);
      if (!product || product.kind !== "finished") throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0645\u0646\u062A\u062C \u0627\u0644\u0646\u0647\u0627\u0626\u064A");
      const qty = Number(input.qty) || 0;
      if (qty <= 0) throw new Error("\u0623\u062F\u062E\u0644 \u0639\u062F\u062F \u0627\u0644\u0648\u062D\u062F\u0627\u062A \u0627\u0644\u0645\u0637\u0644\u0648\u0628 \u0625\u0646\u062A\u0627\u062C\u0647");
      const rec = recipeFor(product.id, input.recipeId);
      if (!rec) throw new Error("\u0644\u0627 \u062A\u0648\u062C\u062F \u0648\u0635\u0641\u0629 \u0625\u0646\u062A\u0627\u062C \u0644\u0647\u0630\u0627 \u0627\u0644\u0645\u0646\u062A\u062C. \u0623\u0646\u0634\u0626 \u0648\u0635\u0641\u0629 \u0623\u0648\u0644\u0627\u064B.");
      const baseWeight = Number(rec.baseWeight) || 0;
      const packWeight = Number(input.packWeight) || 0;
      const weightFactor = baseWeight > 0 && packWeight > 0 ? packWeight / baseWeight : 1;
      const rows = [];
      let materialCost = 0, shortage = false;
      for (const c of rec.components) {
        const item = d2.items.find((i) => i.id === c.itemId);
        if (!item) continue;
        const perUnit = r3(c.qty * weightFactor);
        const need = r3(perUnit * qty);
        const p = st2.previewConsume(item, need);
        materialCost += p.cost;
        if (p.shortage > 0) shortage = true;
        rows.push({
          itemId: item.id,
          itemName: item.name,
          unit: item.unit,
          qtyPerUnit: perUnit,
          qty: need,
          available: item.qty,
          unitCost: p.unitCost,
          cost: p.cost,
          shortage: p.shortage
        });
      }
      const workers = Number(input.workers || 0);
      const dayWage = Number(input.dayWage || 0);
      const labor = input.laborDirect != null && input.laborDirect !== "" ? r2(input.laborDirect) : workers > 0 ? r2(workers * dayWage) : r2((rec.laborPerUnit || 0) * qty);
      const overhead = input.overheadPerUnit != null && input.overheadPerUnit !== "" ? r2(Number(input.overheadPerUnit) * qty) : r2(rec.overheadPerUnit * qty);
      const extra = input.extraPerUnit != null && input.extraPerUnit !== "" ? r2(Number(input.extraPerUnit) * qty) : r2(rec.extraPerUnit * qty);
      const wasteCost = r2((input.waste || []).reduce((s, w) => s + (Number(w.cost) || 0), 0));
      const total = r2(materialCost + labor + overhead + extra + wasteCost);
      const unitCost = qty > 0 ? r2(total / qty) : 0;
      const salePrice = r2(product.salePrice || 0);
      const profit = r2(salePrice - unitCost);
      const margin = salePrice > 0 ? r2(profit / salePrice * 100) : 0;
      return {
        productId: product.id,
        productName: product.name,
        qty,
        recipe: rec,
        baseWeight,
        packWeight,
        weightFactor: r3(weightFactor),
        rows,
        materialCost: r2(materialCost),
        labor,
        overhead,
        extra,
        wasteCost,
        total,
        unitCost,
        salePrice,
        profit,
        margin,
        shortage
      };
    }
    function createProduction(input) {
      const d2 = doc();
      const calc = computeProduction(input);
      const qty = calc.qty;
      const actualQty = input.actualQty != null && input.actualQty !== "" ? Number(input.actualQty) : qty;
      if (actualQty <= 0) throw new Error("\u0627\u0644\u0643\u0645\u064A\u0629 \u0627\u0644\u0641\u0639\u0644\u064A\u0629 \u064A\u062C\u0628 \u0623\u0646 \u062A\u0643\u0648\u0646 \u0623\u0643\u0628\u0631 \u0645\u0646 \u0635\u0641\u0631");
      if (calc.shortage && !d2.settings.allowNegativeStock) {
        const missing = calc.rows.filter((r) => r.shortage > 0).map((r) => `${r.itemName} (\u0646\u0627\u0642\u0635 ${r.shortage})`).join("\u060C ");
        throw new Error("\u062E\u0627\u0645\u0627\u062A \u063A\u064A\u0631 \u0645\u062A\u0648\u0641\u0631\u0629: " + missing);
      }
      const product = st2.findItem(calc.productId);
      const order = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("production"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        productId: product.id,
        productName: product.name,
        recipeId: calc.recipe.id,
        recipeVersion: calc.recipe.version,
        recipeSnapshot: JSON.parse(JSON.stringify(calc.recipe)),
        plannedQty: qty,
        actualQty: r3(actualQty),
        packWeight: calc.packWeight || 0,
        weightFactor: calc.weightFactor || 1,
        components: [],
        materialCost: 0,
        laborCost: calc.labor,
        overheadCost: calc.overhead,
        extraCost: calc.extra,
        waste: [],
        wasteCost: 0,
        totalCost: 0,
        unitCost: 0,
        notes: input.notes || "",
        createdAt: (/* @__PURE__ */ new Date()).toISOString()
      };
      for (const row of calc.rows) {
        const item = st2.findItem(row.itemId);
        const res = st2.consume(item, row.qty);
        st2.movement({
          date: order.date,
          itemId: item.id,
          kind: "production_out",
          qty: -row.qty,
          unitCost: res.unitCost,
          refType: "production",
          refId: order.id,
          refNo: order.no,
          note: "\u0627\u0633\u062A\u0647\u0644\u0627\u0643 \u0625\u0646\u062A\u0627\u062C " + product.name
        });
        order.components.push({
          itemId: item.id,
          itemName: item.name,
          unit: item.unit,
          qtyPerUnit: row.qtyPerUnit,
          qty: row.qty,
          unitCost: res.unitCost,
          cost: res.cost
        });
        order.materialCost = r2(order.materialCost + res.cost);
      }
      for (const w of input.waste || []) {
        if (!w.itemId || !(Number(w.qty) > 0)) continue;
        const item = st2.findItem(w.itemId);
        const res = st2.consume(item, Number(w.qty));
        st2.movement({
          date: order.date,
          itemId: item.id,
          kind: "waste",
          qty: -Number(w.qty),
          unitCost: res.unitCost,
          refType: "production",
          refId: order.id,
          refNo: order.no,
          note: "\u0647\u0627\u0644\u0643: " + (w.reason || "")
        });
        order.waste.push({ itemId: item.id, itemName: item.name, qty: r3(w.qty), unitCost: res.unitCost, cost: res.cost, reason: w.reason || "" });
        order.wasteCost = r2(order.wasteCost + res.cost);
      }
      order.totalCost = r2(order.materialCost + order.laborCost + order.overheadCost + order.extraCost + order.wasteCost);
      order.unitCost = r2(order.totalCost / order.actualQty);
      st2.addBatch(product, {
        qty: order.actualQty,
        unitPrice: order.unitCost,
        date: order.date,
        refType: "production",
        refId: order.id,
        note: "\u0625\u0646\u062A\u0627\u062C " + order.no
      });
      st2.movement({
        date: order.date,
        itemId: product.id,
        kind: "production_in",
        qty: order.actualQty,
        unitCost: order.unitCost,
        refType: "production",
        refId: order.id,
        refNo: order.no,
        note: "\u0625\u0646\u062A\u0627\u062C " + order.no
      });
      product.lastCost = order.unitCost;
      d2.production.unshift(order);
      dbm2.audit("production.create", `${order.no} - ${product.name} - ${order.actualQty} \u0648\u062D\u062F\u0629 \u0628\u062A\u0643\u0644\u0641\u0629 ${order.unitCost}`);
      dbm2.save();
      return order;
    }
    function customerById(id) {
      return doc().customers.find((c) => c.id === id);
    }
    function customerBalance(id) {
      const d2 = doc();
      const c = customerById(id);
      if (!c) return 0;
      const sold = d2.sales.filter((s) => s.customerId === id).reduce((a, s) => a + s.total, 0);
      const returned = d2.saleReturns.filter((r) => r.customerId === id).reduce((a, r) => a + r.total, 0);
      const paidOnInvoice = d2.sales.filter((s) => s.customerId === id).reduce((a, s) => a + (Number(s.paid) || 0), 0);
      const paid = d2.payments.filter((p) => p.type === "customer" && p.partyId === id).reduce((a, p) => a + p.amount, 0);
      return r2((Number(c.opening) || 0) + sold - returned - paidOnInvoice - paid);
    }
    function createSale(input) {
      const d2 = doc();
      const customer = customerById(input.customerId);
      if (!customer) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0639\u0645\u064A\u0644");
      const lines = (input.lines || []).filter((l) => l.itemId && Number(l.qty) > 0);
      if (!lines.length) throw new Error("\u0623\u0636\u0641 \u0635\u0646\u0641\u0627\u064B \u0648\u0627\u062D\u062F\u0627\u064B \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644");
      const sale = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("sale"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        customerId: customer.id,
        customerName: customer.name,
        lines: [],
        discount: r2(input.discount || 0),
        total: 0,
        costTotal: 0,
        profit: 0,
        paid: 0,
        method: input.method || "\u0646\u0642\u062F\u064A",
        dueDate: input.dueDate ? new Date(input.dueDate).toISOString() : null,
        notes: input.notes || "",
        createdAt: (/* @__PURE__ */ new Date()).toISOString()
      };
      let gross = 0, cost = 0;
      for (const l of lines) {
        const item = st2.findItem(l.itemId);
        if (item.kind !== "finished") throw new Error(`\xAB${item.name}\xBB \u0644\u064A\u0633 \u0645\u0646\u062A\u062C\u0627\u064B \u0646\u0647\u0627\u0626\u064A\u0627\u064B`);
        const qty = Number(l.qty);
        const price = r2(l.unitPrice);
        const disc = r2(l.discount || 0);
        const perCarton = Number(item.unitsPerCarton) || 0;
        const isUnit = l.saleUnit === "unit" && perCarton > 0;
        const stockQty = isUnit ? r3(qty / perCarton) : qty;
        const res = st2.consume(item, stockQty);
        st2.movement({
          date: sale.date,
          itemId: item.id,
          kind: "sale",
          qty: -stockQty,
          unitCost: res.unitCost,
          refType: "sale",
          refId: sale.id,
          refNo: sale.no,
          note: "\u0628\u064A\u0639 \u0644\u0644\u0639\u0645\u064A\u0644 " + customer.name
        });
        const lineTotal = r2(qty * price - disc);
        gross += lineTotal;
        cost += res.cost;
        sale.lines.push({
          itemId: item.id,
          itemName: item.name,
          unit: isUnit ? "\u0639\u0628\u0648\u0629" : item.unit,
          qty: r3(qty),
          saleUnit: isUnit ? "unit" : "carton",
          stockQty: r3(stockQty),
          unitPrice: price,
          discount: disc,
          lineTotal,
          unitCost: res.unitCost,
          unitCostEach: perCarton > 0 ? r2(res.unitCost / perCarton) : res.unitCost,
          cost: res.cost
        });
      }
      sale.total = r2(gross - sale.discount);
      sale.costTotal = r2(cost);
      sale.profit = r2(sale.total - sale.costTotal);
      const paid = Math.min(r2(input.paid || 0), sale.total);
      sale.paid = paid;
      sale.remaining = r2(sale.total - paid);
      d2.sales.unshift(sale);
      if (paid > 0) {
        treasury({
          date: sale.date,
          dir: "in",
          amount: paid,
          reason: "\u062A\u062D\u0635\u064A\u0644 \u0645\u0639 \u0641\u0627\u062A\u0648\u0631\u0629 \u0628\u064A\u0639",
          party: customer.name,
          refType: "sale",
          refId: sale.id,
          refNo: sale.no
        });
      }
      dbm2.audit("sale.create", `${sale.no} - ${customer.name} - ${sale.total}`);
      dbm2.save();
      return sale;
    }
    function createSaleReturn(input) {
      const d2 = doc();
      const sale = d2.sales.find((s) => s.id === input.saleId);
      if (!sale) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629");
      const lines = (input.lines || []).filter((l) => l.itemId && Number(l.qty) > 0);
      if (!lines.length) throw new Error("\u062D\u062F\u062F \u0627\u0644\u0623\u0635\u0646\u0627\u0641 \u0627\u0644\u0645\u0631\u062A\u062C\u0639\u0629");
      const ret = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("return"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        saleId: sale.id,
        saleNo: sale.no,
        customerId: sale.customerId,
        customerName: sale.customerName,
        lines: [],
        total: 0,
        costTotal: 0,
        refund: r2(input.refund || 0),
        notes: input.notes || ""
      };
      for (const l of lines) {
        const item = st2.findItem(l.itemId);
        const perCarton = Number(item.unitsPerCarton) || 0;
        const isUnit = l.saleUnit === "unit" && perCarton > 0;
        const qty = isUnit ? Number((Number(l.qty) / perCarton).toFixed(3)) : Number(l.qty);
        const cost = r2(item.avgCost || 0);
        st2.addBatch(item, { qty, unitPrice: cost, date: ret.date, refType: "sale_return", refId: ret.id, note: "\u0645\u0631\u062A\u062C\u0639 " + sale.no });
        st2.movement({
          date: ret.date,
          itemId: item.id,
          kind: "return",
          qty,
          unitCost: cost,
          refType: "sale_return",
          refId: ret.id,
          refNo: ret.no,
          note: "\u0645\u0631\u062A\u062C\u0639 \u0645\u0646 " + sale.customerName
        });
        const lineTotal = r2(qty * Number(l.unitPrice || 0));
        ret.lines.push({ itemId: item.id, itemName: item.name, qty: r3(qty), unitPrice: r2(l.unitPrice), lineTotal, cost });
        ret.total = r2(ret.total + lineTotal);
        ret.costTotal = r2(ret.costTotal + cost * qty);
      }
      d2.saleReturns.unshift(ret);
      if (ret.refund > 0) {
        treasury({ date: ret.date, dir: "out", amount: ret.refund, reason: "\u0631\u062F \u0645\u0628\u0644\u063A \u0645\u0631\u062A\u062C\u0639", party: sale.customerName, refType: "sale_return", refId: ret.id, refNo: ret.no });
      }
      dbm2.audit("sale.return", `${ret.no} - ${sale.no} - ${ret.total}`);
      dbm2.save();
      return ret;
    }
    function createPayment(input) {
      const d2 = doc();
      const amount = r2(input.amount);
      if (!(amount > 0)) throw new Error("\u0623\u062F\u062E\u0644 \u0645\u0628\u0644\u063A\u0627\u064B \u0635\u062D\u064A\u062D\u0627\u064B");
      const type = input.type === "supplier" ? "supplier" : "customer";
      const party = type === "supplier" ? supplierById(input.partyId) : customerById(input.partyId);
      if (!party) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0637\u0631\u0641");
      const p = {
        id: dbm2.newId(),
        no: dbm2.nextNumber(type === "supplier" ? "payment" : "receipt"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        type,
        partyId: party.id,
        partyName: party.name,
        amount,
        method: input.method || "\u0646\u0642\u062F\u064A",
        refNo: input.refNo || "",
        notes: input.notes || ""
      };
      const payDay = (p.date || "").slice(0, 10);
      const dup = d2.payments.find((x) => x.type === type && x.partyId === party.id && Math.abs(x.amount - amount) < 5e-3 && (x.date || "").slice(0, 10) === payDay && (x.refNo || "") === (input.refNo || ""));
      if (dup) throw new Error(`\u0647\u0630\u0647 \u0627\u0644\u062F\u0641\u0639\u0629 \u0645\u0633\u062C\u0644\u0629 \u0628\u0627\u0644\u0641\u0639\u0644 \u0628\u0631\u0642\u0645 ${dup.no} (\u0646\u0641\u0633 \u0627\u0644\u0637\u0631\u0641 \u0648\u0627\u0644\u0645\u0628\u0644\u063A \u0648\u0627\u0644\u062A\u0627\u0631\u064A\u062E). \u0644\u0648 \u0647\u064A \u062F\u0641\u0639\u0629 \u0645\u062E\u062A\u0644\u0641\u0629 \u0623\u0636\u0641 \u0631\u0642\u0645 \u0645\u0631\u062C\u0639 \u0645\u062E\u062A\u0644\u0641.`);
      d2.payments.unshift(p);
      treasury({
        date: p.date,
        dir: type === "supplier" ? "out" : "in",
        amount,
        reason: type === "supplier" ? "\u0633\u062F\u0627\u062F \u0645\u0648\u0631\u062F" : "\u062A\u062D\u0635\u064A\u0644 \u0645\u0646 \u0639\u0645\u064A\u0644",
        party: party.name,
        refType: "payment",
        refId: p.id,
        refNo: p.no
      });
      dbm2.audit("payment.create", `${p.no} - ${party.name} - ${amount}`);
      dbm2.save();
      return p;
    }
    function createExpense(input) {
      const d2 = doc();
      const amount = r2(input.amount);
      if (!(amount > 0)) throw new Error("\u0623\u062F\u062E\u0644 \u0645\u0628\u0644\u063A\u0627\u064B \u0635\u062D\u064A\u062D\u0627\u064B");
      const e = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("expense"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        category: input.category || "\u0623\u062E\u0631\u0649",
        amount,
        payee: input.payee || "",
        method: input.method || "\u0646\u0642\u062F\u064A",
        notes: input.notes || ""
      };
      d2.expenses.unshift(e);
      treasury({ date: e.date, dir: "out", amount, reason: "\u0645\u0635\u0631\u0648\u0641: " + e.category, party: e.payee, refType: "expense", refId: e.id, refNo: e.no });
      dbm2.audit("expense.create", `${e.no} - ${e.category} - ${amount}`);
      dbm2.save();
      return e;
    }
    function adjustStock(input) {
      const d2 = doc();
      const item = st2.findItem(input.itemId);
      const counted = Number(input.counted);
      if (!(counted >= 0)) throw new Error("\u0623\u062F\u062E\u0644 \u0627\u0644\u0643\u0645\u064A\u0629 \u0627\u0644\u0641\u0639\u0644\u064A\u0629");
      const diff = r3(counted - Number(item.qty || 0));
      if (Math.abs(diff) < 1e-4) throw new Error("\u0644\u0627 \u064A\u0648\u062C\u062F \u0641\u0631\u0642");
      const unitCost = r2(input.unitCost != null && input.unitCost !== "" ? input.unitCost : item.avgCost);
      const adj = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("adjust"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        itemId: item.id,
        itemName: item.name,
        before: item.qty,
        counted: r3(counted),
        diff,
        unitCost,
        value: r2(Math.abs(diff) * unitCost),
        reason: input.reason || "",
        notes: input.notes || ""
      };
      if (diff > 0) st2.addBatch(item, { qty: diff, unitPrice: unitCost, date: adj.date, refType: "adjust", refId: adj.id, note: "\u062A\u0633\u0648\u064A\u0629 \u062C\u0631\u062F" });
      else st2.consume(item, Math.abs(diff));
      st2.movement({ date: adj.date, itemId: item.id, kind: "adjust", qty: diff, unitCost, refType: "adjust", refId: adj.id, refNo: adj.no, note: "\u062C\u0631\u062F: " + adj.reason });
      d2.adjustments.unshift(adj);
      dbm2.audit("stock.adjust", `${adj.no} - ${item.name} - ${diff}`);
      dbm2.save();
      return adj;
    }
    function createPurchaseReturn(input) {
      const d2 = doc();
      const pur = d2.purchases.find((x) => x.id === input.purchaseId);
      if (!pur) throw new Error("\u0627\u062E\u062A\u0631 \u0641\u0627\u062A\u0648\u0631\u0629 \u0627\u0644\u0634\u0631\u0627\u0621");
      const lines = (input.lines || []).filter((l) => l.itemId && Number(l.qty) > 0);
      if (!lines.length) throw new Error("\u062D\u062F\u062F \u0627\u0644\u0643\u0645\u064A\u0627\u062A \u0627\u0644\u0645\u0631\u062A\u062C\u0639\u0629");
      const ret = {
        id: dbm2.newId(),
        no: dbm2.nextNumber("pret"),
        date: input.date ? new Date(input.date).toISOString() : (/* @__PURE__ */ new Date()).toISOString(),
        purchaseId: pur.id,
        purchaseNo: pur.no,
        supplierId: pur.supplierId,
        supplierName: pur.supplierName,
        lines: [],
        total: 0,
        refund: r2(input.refund || 0),
        notes: input.notes || ""
      };
      for (const l of lines) {
        const item = st2.findItem(l.itemId);
        if (!item) throw new Error("\u0635\u0646\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
        const qty = Number(l.qty);
        const res = st2.consume(item, qty);
        st2.movement({
          date: ret.date,
          itemId: item.id,
          kind: "purchase_return",
          qty: -qty,
          unitCost: res.unitCost,
          refType: "purchase_return",
          refId: ret.id,
          refNo: ret.no,
          note: "\u0645\u0631\u062A\u062C\u0639 \u0645\u0634\u062A\u0631\u064A\u0627\u062A " + pur.no + " - " + pur.supplierName
        });
        const unitPrice = r2(l.unitPrice != null && l.unitPrice !== "" ? l.unitPrice : 0);
        const lineTotal = r2(qty * unitPrice);
        ret.lines.push({ itemId: item.id, itemName: item.name, unit: item.unit, qty: r3(qty), unitPrice, lineTotal, unitCost: res.unitCost });
        ret.total = r2(ret.total + lineTotal);
      }
      d2.purchaseReturns.unshift(ret);
      if (ret.refund > 0) {
        treasury({
          date: ret.date,
          dir: "in",
          amount: ret.refund,
          reason: "\u0627\u0633\u062A\u0631\u062F\u0627\u062F \u0645\u0631\u062A\u062C\u0639 \u0645\u0634\u062A\u0631\u064A\u0627\u062A",
          party: pur.supplierName,
          refType: "purchase_return",
          refId: ret.id,
          refNo: ret.no
        });
      }
      dbm2.audit("purchase.return", `${ret.no} - ${pur.no} - ${ret.total}`);
      dbm2.save();
      return ret;
    }
    function updatePurchase(id, input) {
      const d2 = doc();
      const pur = d2.purchases.find((x) => x.id === id);
      if (!pur) throw new Error("\u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
      const before = { date: pur.date, dueDate: pur.dueDate, notes: pur.notes, method: pur.method };
      if (input.date) pur.date = new Date(input.date).toISOString();
      if ("dueDate" in input) pur.dueDate = input.dueDate ? new Date(input.dueDate).toISOString() : null;
      if ("notes" in input) pur.notes = input.notes || "";
      if (input.method) pur.method = input.method;
      pur.editedAt = (/* @__PURE__ */ new Date()).toISOString();
      pur.editCount = (pur.editCount || 0) + 1;
      dbm2.audit("purchase.edit", `${pur.no}: ${JSON.stringify(before)} \u2192 ${JSON.stringify({ date: pur.date, dueDate: pur.dueDate, notes: pur.notes, method: pur.method })}`);
      dbm2.save();
      return pur;
    }
    function updateSale(input) {
      const d2 = doc();
      const sale = d2.sales.find((s) => s.id === input.id);
      if (!sale) throw new Error("\u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
      const customer = customerById(input.customerId || sale.customerId);
      if (!customer) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0639\u0645\u064A\u0644");
      const lines = (input.lines || []).filter((l) => l.itemId && Number(l.qty) > 0);
      if (!lines.length) throw new Error("\u0623\u0636\u0641 \u0635\u0646\u0641\u0627\u064B \u0648\u0627\u062D\u062F\u0627\u064B \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644");
      const before = {
        customer: sale.customerName,
        total: sale.total,
        paid: sale.paid,
        lines: sale.lines.map((l) => `${l.itemName}\xD7${l.qty}`).join("\u060C ")
      };
      for (const l of sale.lines) {
        const item = st2.findItem(l.itemId);
        if (!item) continue;
        const backQty = Number(l.stockQty || l.qty);
        st2.addBatch(item, {
          qty: backQty,
          unitPrice: l.unitCost || 0,
          date: (/* @__PURE__ */ new Date()).toISOString(),
          refType: "sale_edit",
          refId: sale.id,
          note: "\u0625\u0631\u062C\u0627\u0639 \u0644\u062A\u0639\u062F\u064A\u0644 \u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 " + sale.no
        });
        st2.movement({
          date: (/* @__PURE__ */ new Date()).toISOString(),
          itemId: item.id,
          kind: "sale_edit_back",
          qty: backQty,
          unitCost: l.unitCost || 0,
          refType: "sale",
          refId: sale.id,
          refNo: sale.no,
          note: "\u0625\u0631\u062C\u0627\u0639 \u0623\u0635\u0646\u0627\u0641 \u0644\u062A\u0639\u062F\u064A\u0644 \u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 " + sale.no
        });
      }
      if (sale.paid > 0) {
        treasury({
          date: (/* @__PURE__ */ new Date()).toISOString(),
          dir: "out",
          amount: sale.paid,
          reason: "\u0639\u0643\u0633 \u062A\u062D\u0635\u064A\u0644 \u0644\u062A\u0639\u062F\u064A\u0644 \u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629",
          party: sale.customerName,
          refType: "sale_edit",
          refId: sale.id,
          refNo: sale.no
        });
      }
      sale.customerId = customer.id;
      sale.customerName = customer.name;
      if (input.date) sale.date = new Date(input.date).toISOString();
      if ("dueDate" in input) sale.dueDate = input.dueDate ? new Date(input.dueDate).toISOString() : null;
      if (input.method) sale.method = input.method;
      if ("notes" in input) sale.notes = input.notes || "";
      sale.discount = r2(input.discount || 0);
      sale.lines = [];
      let gross = 0, cost = 0;
      for (const l of lines) {
        const item = st2.findItem(l.itemId);
        if (item.kind !== "finished") throw new Error(`\xAB${item.name}\xBB \u0644\u064A\u0633 \u0645\u0646\u062A\u062C\u0627\u064B \u0646\u0647\u0627\u0626\u064A\u0627\u064B`);
        const qty = Number(l.qty);
        const price = r2(l.unitPrice);
        const disc = r2(l.discount || 0);
        const perCarton = Number(item.unitsPerCarton) || 0;
        const isUnit = l.saleUnit === "unit" && perCarton > 0;
        const stockQty = isUnit ? r3(qty / perCarton) : qty;
        const res = st2.consume(item, stockQty);
        st2.movement({
          date: sale.date,
          itemId: item.id,
          kind: "sale",
          qty: -stockQty,
          unitCost: res.unitCost,
          refType: "sale",
          refId: sale.id,
          refNo: sale.no,
          note: "\u062A\u0639\u062F\u064A\u0644 \u0641\u0627\u062A\u0648\u0631\u0629 - \u0628\u064A\u0639 \u0644\u0644\u0639\u0645\u064A\u0644 " + customer.name
        });
        const lineTotal = r2(qty * price - disc);
        gross += lineTotal;
        cost += res.cost;
        sale.lines.push({
          itemId: item.id,
          itemName: item.name,
          unit: isUnit ? "\u0639\u0628\u0648\u0629" : item.unit,
          qty: r3(qty),
          saleUnit: isUnit ? "unit" : "carton",
          stockQty: r3(stockQty),
          unitPrice: price,
          discount: disc,
          lineTotal,
          unitCost: res.unitCost,
          unitCostEach: perCarton > 0 ? r2(res.unitCost / perCarton) : res.unitCost,
          cost: res.cost
        });
      }
      sale.total = r2(gross - sale.discount);
      sale.costTotal = r2(cost);
      sale.profit = r2(sale.total - sale.costTotal);
      const paid = Math.min(r2(input.paid || 0), sale.total);
      sale.paid = paid;
      sale.remaining = r2(sale.total - paid);
      if (paid > 0) {
        treasury({
          date: sale.date,
          dir: "in",
          amount: paid,
          reason: "\u062A\u062D\u0635\u064A\u0644 \u0645\u0639 \u0641\u0627\u062A\u0648\u0631\u0629 \u0628\u064A\u0639 (\u0628\u0639\u062F \u062A\u0639\u062F\u064A\u0644)",
          party: customer.name,
          refType: "sale",
          refId: sale.id,
          refNo: sale.no
        });
      }
      sale.editedAt = (/* @__PURE__ */ new Date()).toISOString();
      sale.editCount = (sale.editCount || 0) + 1;
      sale.editLog = sale.editLog || [];
      sale.editLog.unshift({
        at: sale.editedAt,
        before: `${before.customer} - ${before.total} - \u0645\u062F\u0641\u0648\u0639 ${before.paid} - ${before.lines}`,
        after: `${sale.customerName} - ${sale.total} - \u0645\u062F\u0641\u0648\u0639 ${sale.paid} - ${sale.lines.map((l) => `${l.itemName}\xD7${l.qty}`).join("\u060C ")}`
      });
      dbm2.audit("sale.edit", `${sale.no}: ${sale.editLog[0].before} \u2192 ${sale.editLog[0].after}`);
      dbm2.save();
      return sale;
    }
    function deletePayment(id) {
      const d2 = doc();
      const pay = d2.payments.find((x) => x.id === id);
      if (!pay) throw new Error("\u0627\u0644\u062F\u0641\u0639\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
      d2.payments = d2.payments.filter((x) => x.id !== id);
      d2.treasury = d2.treasury.filter((t) => !(t.refType === "payment" && t.refId === pay.id));
      dbm2.audit("payment.delete", `${pay.no} - ${pay.partyName} - ${pay.amount}`);
      dbm2.save();
      return { ok: true };
    }
    function alerts(todayStr) {
      const d2 = doc();
      const today = todayStr || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
      const day = (x) => (x || "").slice(0, 10);
      const supplierDue = d2.purchases.filter((p) => p.dueDate && r2(p.total - p.paid) > 5e-3 && day(p.dueDate) <= today).map((p) => ({ id: p.id, no: p.no, party: p.supplierName, date: day(p.date), dueDate: day(p.dueDate), remaining: r2(p.total - p.paid), daysLate: Math.round((new Date(today) - new Date(day(p.dueDate))) / 864e5) })).sort((a, b) => b.daysLate - a.daysLate);
      const customerDue = d2.sales.filter((s) => s.remaining > 5e-3 && (s.dueDate ? day(s.dueDate) <= today : (new Date(today) - new Date(day(s.date))) / 864e5 >= 30)).map((s) => {
        const base = s.dueDate ? day(s.dueDate) : day(s.date);
        return { id: s.id, no: s.no, party: s.customerName, date: day(s.date), dueDate: s.dueDate ? day(s.dueDate) : "\u0628\u062F\u0648\u0646 \u0627\u0633\u062A\u062D\u0642\u0627\u0642", remaining: r2(s.remaining), daysLate: Math.round((new Date(today) - new Date(base)) / 864e5) };
      }).sort((a, b) => b.daysLate - a.daysLate);
      const followups = (d2.followups || []).filter((f) => f.state !== "done" && f.dueDate && f.dueDate <= today).map((f) => ({ id: f.id, party: f.customerName, dueDate: f.dueDate, notes: f.notes || "", daysLate: Math.round((new Date(today) - new Date(f.dueDate)) / 864e5) }));
      const payrollDay = Math.min(28, Math.max(1, Number(d2.settings.payrollDay) || 28));
      const y = today.slice(0, 4), m = today.slice(5, 7);
      const dueDate = `${y}-${m}-${String(payrollDay).padStart(2, "0")}`;
      const monthKey = `${y}-${m}`;
      const activeEmployees = d2.employees.filter((e) => e.active !== false);
      const paidThisMonth = (d2.payrolls || []).filter((pr) => String(pr.date || "").slice(0, 7) === monthKey);
      const paidIds = new Set(paidThisMonth.map((pr) => pr.employeeId));
      const unpaidEmployees = activeEmployees.filter((e) => !paidIds.has(e.id));
      const payrollDue = {
        dueDate,
        day: payrollDay,
        employees: activeEmployees.length,
        paidCount: paidThisMonth.length,
        unpaidCount: unpaidEmployees.length,
        unpaidNames: unpaidEmployees.slice(0, 8).map((e) => e.name),
        estimatedTotal: r2(unpaidEmployees.reduce((a, e) => a + (Number(e.wage) || 0), 0)),
        overdue: today > dueDate && unpaidEmployees.length > 0,
        dueSoon: today <= dueDate && (new Date(dueDate) - new Date(today)) / 864e5 <= 3 && unpaidEmployees.length > 0
      };
      const cap = 50;
      return {
        today,
        supplierDue: supplierDue.slice(0, cap),
        customerDue: customerDue.slice(0, cap),
        followups: followups.slice(0, cap),
        payrollDue,
        truncated: { supplierDue: supplierDue.length > cap, customerDue: customerDue.length > cap, followups: followups.length > cap },
        counts: {
          supplierDue: supplierDue.length,
          customerDue: customerDue.length,
          followups: followups.length,
          payrollUnpaid: payrollDue.unpaidCount,
          payrollOverdue: payrollDue.overdue ? 1 : 0,
          supplierAmount: r2(supplierDue.reduce((a, x) => a + x.remaining, 0)),
          customerAmount: r2(customerDue.reduce((a, x) => a + x.remaining, 0))
        }
      };
    }
    module2.exports = {
      r2,
      treasury,
      treasuryBalance,
      supplierBalance,
      customerBalance,
      savePurchase,
      saveRecipe,
      recipeFor,
      computeProduction,
      createProduction,
      createSale,
      createSaleReturn,
      createPayment,
      createExpense,
      adjustStock,
      createPurchaseReturn,
      updatePurchase,
      updateSale,
      deletePayment,
      alerts
    };
  }
});

// lib/reports.js
var require_reports = __commonJS({
  "lib/reports.js"(exports2, module2) {
    "use strict";
    var dbm2 = require_db();
    var biz2 = require_biz();
    var r2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
    var r3 = (n) => Math.round((Number(n) || 0) * 1e3) / 1e3;
    var doc = () => dbm2.load();
    var day = (iso) => (iso || "").slice(0, 10);
    var month = (iso) => (iso || "").slice(0, 7);
    function inRange(iso, from, to) {
      const d2 = day(iso);
      if (from && d2 < from) return false;
      if (to && d2 > to) return false;
      return true;
    }
    function salesRows(from, to) {
      return doc().sales.filter((s) => inRange(s.date, from, to));
    }
    function purchaseRows(from, to) {
      return doc().purchases.filter((p) => inRange(p.date, from, to));
    }
    function productionRows(from, to) {
      return doc().production.filter((p) => inRange(p.date, from, to));
    }
    function expenseRows(from, to) {
      return doc().expenses.filter((e) => inRange(e.date, from, to));
    }
    var REPORTS = {};
    REPORTS.sales_daily = ({ from, to }) => {
      const map = /* @__PURE__ */ new Map();
      for (const s of salesRows(from, to)) {
        const k = day(s.date);
        const cur = map.get(k) || { day: k, count: 0, total: 0, cost: 0, profit: 0, paid: 0 };
        cur.count++;
        cur.total += s.total;
        cur.cost += s.costTotal;
        cur.profit += s.profit;
        cur.paid += s.paid;
        map.set(k, cur);
      }
      const rows = [...map.values()].sort((a, b) => a.day.localeCompare(b.day)).map((r) => [r.day, r.count, r2(r.total), r2(r.cost), r2(r.profit), r2(r.total - r.paid)]);
      return { title: "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0627\u0644\u064A\u0648\u0645\u064A\u0629", head: ["\u0627\u0644\u062A\u0627\u0631\u064A\u062E", "\u0639\u062F\u062F \u0627\u0644\u0641\u0648\u0627\u062A\u064A\u0631", "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u0627\u0644\u0631\u0628\u062D", "\u063A\u064A\u0631 \u0627\u0644\u0645\u062D\u0635\u0651\u0644"], rows, totals: sumRows(rows, [2, 3, 4, 5]) };
    };
    REPORTS.sales_monthly = ({ from, to }) => {
      const map = /* @__PURE__ */ new Map();
      for (const s of salesRows(from, to)) {
        const k = month(s.date);
        const cur = map.get(k) || { m: k, count: 0, total: 0, cost: 0, profit: 0 };
        cur.count++;
        cur.total += s.total;
        cur.cost += s.costTotal;
        cur.profit += s.profit;
        map.set(k, cur);
      }
      const rows = [...map.values()].sort((a, b) => a.m.localeCompare(b.m)).map((r) => [r.m, r.count, r2(r.total), r2(r.cost), r2(r.profit)]);
      return { title: "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0627\u0644\u0634\u0647\u0631\u064A\u0629", head: ["\u0627\u0644\u0634\u0647\u0631", "\u0639\u062F\u062F \u0627\u0644\u0641\u0648\u0627\u062A\u064A\u0631", "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u0627\u0644\u0631\u0628\u062D"], rows, totals: sumRows(rows, [2, 3, 4]) };
    };
    REPORTS.purchases = ({ from, to }) => {
      const rows = purchaseRows(from, to).map((p) => [
        day(p.date),
        p.no,
        p.supplierName,
        r2(p.gross),
        r2(p.transport + p.loading),
        r2(p.total),
        r2(p.paid),
        r2(p.total - p.paid)
      ]).sort((a, b) => a[0].localeCompare(b[0]));
      return { title: "\u0627\u0644\u0645\u0634\u062A\u0631\u064A\u0627\u062A", head: ["\u0627\u0644\u062A\u0627\u0631\u064A\u062E", "\u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629", "\u0627\u0644\u0645\u0648\u0631\u062F", "\u0642\u064A\u0645\u0629 \u0627\u0644\u0623\u0635\u0646\u0627\u0641", "\u0646\u0642\u0644 \u0648\u062A\u062D\u0645\u064A\u0644", "\u0627\u0644\u0625\u062C\u0645\u0627\u0644\u064A", "\u0627\u0644\u0645\u062F\u0641\u0648\u0639", "\u0627\u0644\u0645\u062A\u0628\u0642\u064A"], rows, totals: sumRows(rows, [3, 4, 5, 6, 7]) };
    };
    REPORTS.stock_move = ({ from, to, itemId }) => {
      let list = doc().movements.filter((m) => inRange(m.date, from, to));
      if (itemId) list = list.filter((m) => m.itemId === itemId);
      const rows = list.slice().sort((a, b) => (a.date || "").localeCompare(b.date)).map((m) => [
        day(m.date),
        m.itemName,
        kindName(m.kind),
        r3(m.qty),
        r2(m.unitCost),
        r2(m.cost),
        m.refNo || "",
        m.note || ""
      ]);
      return { title: "\u062D\u0631\u0643\u0629 \u0627\u0644\u0645\u062E\u0632\u0648\u0646", head: ["\u0627\u0644\u062A\u0627\u0631\u064A\u062E", "\u0627\u0644\u0635\u0646\u0641", "\u0646\u0648\u0639 \u0627\u0644\u062D\u0631\u0643\u0629", "\u0627\u0644\u0643\u0645\u064A\u0629", "\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u0648\u062D\u062F\u0629", "\u0627\u0644\u0642\u064A\u0645\u0629", "\u0627\u0644\u0645\u0633\u062A\u0646\u062F", "\u0645\u0644\u0627\u062D\u0638\u0627\u062A"], rows };
    };
    function kindName(k) {
      return { purchase: "\u0634\u0631\u0627\u0621", production_in: "\u0625\u0646\u062A\u0627\u062C (\u0648\u0627\u0631\u062F)", production_out: "\u0627\u0633\u062A\u0647\u0644\u0627\u0643 \u0625\u0646\u062A\u0627\u062C", sale: "\u0628\u064A\u0639", return: "\u0645\u0631\u062A\u062C\u0639", adjust: "\u062A\u0633\u0648\u064A\u0629 \u062C\u0631\u062F", waste: "\u0647\u0627\u0644\u0643" }[k] || k;
    }
    REPORTS.raw_balance = () => {
      const rows = doc().items.filter((i) => i.kind === "raw").sort((a, b) => a.name.localeCompare(b.name, "ar")).map((i) => [i.code || "", i.name, i.unit || "", r3(i.qty), r2(i.avgCost), r2(i.stockValue), r3(i.minQty || 0), i.qty <= (i.minQty || 0) ? "\u0646\u0627\u0642\u0635" : ""]);
      return { title: "\u0623\u0631\u0635\u062F\u0629 \u0627\u0644\u062E\u0627\u0645\u0627\u062A", head: ["\u0627\u0644\u0643\u0648\u062F", "\u0627\u0644\u062E\u0627\u0645\u0629", "\u0627\u0644\u0648\u062D\u062F\u0629", "\u0627\u0644\u0631\u0635\u064A\u062F", "\u0645\u062A\u0648\u0633\u0637 \u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u0642\u064A\u0645\u0629 \u0627\u0644\u0631\u0635\u064A\u062F", "\u062D\u062F \u0627\u0644\u0637\u0644\u0628", "\u0627\u0644\u062D\u0627\u0644\u0629"], rows, totals: sumRows(rows, [5]) };
    };
    REPORTS.finished_balance = () => {
      const rows = doc().items.filter((i) => i.kind === "finished").sort((a, b) => a.name.localeCompare(b.name, "ar")).map((i) => [i.code || "", i.name, i.unit || "", r3(i.qty), r2(i.avgCost), r2(i.stockValue), r2(i.salePrice || 0), r2((i.salePrice || 0) - i.avgCost)]);
      return { title: "\u0623\u0631\u0635\u062F\u0629 \u0627\u0644\u0645\u0646\u062A\u062C\u0627\u062A \u0627\u0644\u0646\u0647\u0627\u0626\u064A\u0629", head: ["\u0627\u0644\u0643\u0648\u062F", "\u0627\u0644\u0645\u0646\u062A\u062C", "\u0627\u0644\u0648\u062D\u062F\u0629", "\u0627\u0644\u0631\u0635\u064A\u062F", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u0642\u064A\u0645\u0629 \u0627\u0644\u0645\u062E\u0632\u0648\u0646", "\u0633\u0639\u0631 \u0627\u0644\u0628\u064A\u0639", "\u0631\u0628\u062D \u0627\u0644\u0648\u062D\u062F\u0629"], rows, totals: sumRows(rows, [5]) };
    };
    REPORTS.production = ({ from, to }) => {
      const rows = productionRows(from, to).map((p) => [
        day(p.date),
        p.no,
        p.productName,
        r3(p.plannedQty),
        r3(p.actualQty),
        r2(p.materialCost),
        r2(p.laborCost),
        r2(p.wasteCost),
        r2(p.totalCost),
        r2(p.unitCost)
      ]).sort((a, b) => a[0].localeCompare(b[0]));
      return { title: "\u0627\u0644\u0625\u0646\u062A\u0627\u062C", head: ["\u0627\u0644\u062A\u0627\u0631\u064A\u062E", "\u0627\u0644\u0623\u0645\u0631", "\u0627\u0644\u0645\u0646\u062A\u062C", "\u0627\u0644\u0645\u062E\u0637\u0637", "\u0627\u0644\u0645\u0646\u062A\u062C \u0641\u0639\u0644\u064A\u0627\u064B", "\u062E\u0627\u0645\u0627\u062A", "\u0639\u0645\u0627\u0644\u0629", "\u0647\u0627\u0644\u0643", "\u0625\u062C\u0645\u0627\u0644\u064A \u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u0648\u062D\u062F\u0629"], rows, totals: sumRows(rows, [5, 6, 7, 8]) };
    };
    REPORTS.consumption = ({ from, to }) => {
      const map = /* @__PURE__ */ new Map();
      for (const p of productionRows(from, to)) {
        for (const c of p.components) {
          const cur = map.get(c.itemId) || { name: c.itemName, unit: c.unit, qty: 0, cost: 0 };
          cur.qty += c.qty;
          cur.cost += c.cost;
          map.set(c.itemId, cur);
        }
      }
      const rows = [...map.values()].sort((a, b) => b.cost - a.cost).map((r) => [r.name, r.unit || "", r3(r.qty), r2(r.cost)]);
      return { title: "\u0627\u0633\u062A\u0647\u0644\u0627\u0643 \u0627\u0644\u062E\u0627\u0645\u0627\u062A", head: ["\u0627\u0644\u062E\u0627\u0645\u0629", "\u0627\u0644\u0648\u062D\u062F\u0629", "\u0627\u0644\u0643\u0645\u064A\u0629 \u0627\u0644\u0645\u0633\u062A\u0647\u0644\u0643\u0629", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629"], rows, totals: sumRows(rows, [3]) };
    };
    REPORTS.waste = ({ from, to }) => {
      const rows = [];
      for (const p of productionRows(from, to)) {
        for (const w of p.waste || []) rows.push([day(p.date), p.no, w.itemName, r3(w.qty), r2(w.cost), w.reason || ""]);
      }
      return { title: "\u0627\u0644\u0647\u0627\u0644\u0643 \u0648\u0627\u0644\u0641\u0627\u0642\u062F", head: ["\u0627\u0644\u062A\u0627\u0631\u064A\u062E", "\u0627\u0644\u0623\u0645\u0631", "\u0627\u0644\u062E\u0627\u0645\u0629", "\u0627\u0644\u0643\u0645\u064A\u0629", "\u0627\u0644\u0642\u064A\u0645\u0629", "\u0627\u0644\u0633\u0628\u0628"], rows, totals: sumRows(rows, [4]) };
    };
    REPORTS.product_cost = () => {
      const d2 = doc();
      const rows = d2.items.filter((i) => i.kind === "finished").map((i) => {
        const rec = d2.recipes.filter((r) => r.productId === i.id && r.active).sort((a, b) => b.version - a.version)[0];
        return [
          i.name,
          rec ? rec.version : "-",
          r2(i.avgCost),
          r2(i.salePrice || 0),
          r2((i.salePrice || 0) - i.avgCost),
          i.salePrice > 0 ? r2((i.salePrice - i.avgCost) / i.salePrice * 100) : 0
        ];
      });
      return { title: "\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u0645\u0646\u062A\u062C\u0627\u062A", head: ["\u0627\u0644\u0645\u0646\u062A\u062C", "\u0625\u0635\u062F\u0627\u0631 \u0627\u0644\u0648\u0635\u0641\u0629", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u062D\u0627\u0644\u064A\u0629", "\u0633\u0639\u0631 \u0627\u0644\u0628\u064A\u0639", "\u0631\u0628\u062D \u0627\u0644\u0648\u062D\u062F\u0629", "\u0627\u0644\u0647\u0627\u0645\u0634 %"], rows };
    };
    REPORTS.profit_product = ({ from, to }) => {
      const map = /* @__PURE__ */ new Map();
      for (const s of salesRows(from, to)) {
        for (const l of s.lines) {
          const cur = map.get(l.itemId) || { name: l.itemName, qty: 0, total: 0, cost: 0 };
          cur.qty += l.qty;
          cur.total += l.lineTotal;
          cur.cost += l.cost;
          map.set(l.itemId, cur);
        }
      }
      const rows = [...map.values()].sort((a, b) => b.total - b.cost - (a.total - a.cost)).map((r) => [r.name, r3(r.qty), r2(r.total), r2(r.cost), r2(r.total - r.cost), r.total > 0 ? r2((r.total - r.cost) / r.total * 100) : 0]);
      return { title: "\u0627\u0644\u0631\u0628\u062D \u0644\u0643\u0644 \u0645\u0646\u062A\u062C", head: ["\u0627\u0644\u0645\u0646\u062A\u062C", "\u0627\u0644\u0643\u0645\u064A\u0629 \u0627\u0644\u0645\u0628\u0627\u0639\u0629", "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u0627\u0644\u0631\u0628\u062D", "\u0627\u0644\u0647\u0627\u0645\u0634 %"], rows, totals: sumRows(rows, [1, 2, 3, 4]) };
    };
    REPORTS.expenses = ({ from, to }) => {
      const map = /* @__PURE__ */ new Map();
      for (const e of expenseRows(from, to)) {
        const cur = map.get(e.category) || { c: e.category, count: 0, amount: 0 };
        cur.count++;
        cur.amount += e.amount;
        map.set(e.category, cur);
      }
      const rows = [...map.values()].sort((a, b) => b.amount - a.amount).map((r) => [r.c, r.count, r2(r.amount)]);
      return { title: "\u0627\u0644\u0645\u0635\u0631\u0648\u0641\u0627\u062A", head: ["\u0627\u0644\u0628\u0646\u062F", "\u0639\u062F\u062F \u0627\u0644\u062D\u0631\u0643\u0627\u062A", "\u0627\u0644\u0625\u062C\u0645\u0627\u0644\u064A"], rows, totals: sumRows(rows, [2]) };
    };
    REPORTS.pnl = ({ from, to }) => {
      const sales = salesRows(from, to);
      const salesTotal = r2(sales.reduce((a, s) => a + s.total, 0));
      const cogs = r2(sales.reduce((a, s) => a + s.costTotal, 0));
      const returns = r2(doc().saleReturns.filter((x) => inRange(x.date, from, to)).reduce((a, x) => a + x.total, 0));
      const netSales = r2(salesTotal - returns);
      const grossProfit = r2(netSales - cogs);
      const grossMargin = netSales > 0 ? r2(grossProfit / netSales * 100) : 0;
      const cats = /* @__PURE__ */ new Map();
      for (const e of expenseRows(from, to)) cats.set(e.category, r2((cats.get(e.category) || 0) + e.amount));
      const expenses = r2([...cats.values()].reduce((a, v) => a + v, 0));
      const net = r2(grossProfit - expenses);
      const netMargin = netSales > 0 ? r2(net / netSales * 100) : 0;
      const rows = [
        ["\u0625\u062C\u0645\u0627\u0644\u064A \u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A", salesTotal, ""],
        ["\u0645\u0631\u062A\u062C\u0639 \u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A", -returns, ""],
        ["\u0635\u0627\u0641\u064A \u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A", netSales, ""],
        ["\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u0628\u0636\u0627\u0639\u0629 \u0627\u0644\u0645\u0628\u0627\u0639\u0629", -cogs, ""],
        ["\u0625\u062C\u0645\u0627\u0644\u064A \u0627\u0644\u0631\u0628\u062D", grossProfit, grossMargin + "%"]
      ];
      for (const [c, v] of cats) rows.push(["\u0645\u0635\u0631\u0648\u0641: " + c, -v, ""]);
      rows.push(["\u0625\u062C\u0645\u0627\u0644\u064A \u0627\u0644\u0645\u0635\u0631\u0648\u0641\u0627\u062A", -expenses, ""]);
      rows.push(["\u0635\u0627\u0641\u064A \u0627\u0644\u0631\u0628\u062D", net, netMargin + "%"]);
      return { title: "\u0627\u0644\u0623\u0631\u0628\u0627\u062D \u0648\u0627\u0644\u062E\u0633\u0627\u0626\u0631", head: ["\u0627\u0644\u0628\u064A\u0627\u0646", "\u0627\u0644\u0645\u0628\u0644\u063A", "\u0627\u0644\u0646\u0633\u0628\u0629 \u0645\u0646 \u0635\u0627\u0641\u064A \u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A"], rows };
    };
    REPORTS.product_cost_detail = () => {
      const d2 = doc();
      const rows = [];
      for (const p of d2.items.filter((i) => i.kind === "finished")) {
        const rec = d2.recipes.filter((r) => r.productId === p.id && r.active).sort((a, b) => b.version - a.version)[0];
        if (!rec) continue;
        let mat = 0;
        for (const c of rec.components) {
          const it = d2.items.find((i) => i.id === c.itemId);
          if (it) mat += c.qty * (it.avgCost || 0);
        }
        mat = r2(mat);
        const total = r2(mat + (rec.laborPerUnit || 0) + (rec.overheadPerUnit || 0) + (rec.extraPerUnit || 0));
        const price = r2(p.salePrice || 0);
        const profit = r2(price - total);
        rows.push([
          p.name,
          "\u0625\u0635\u062F\u0627\u0631 " + rec.version,
          mat,
          r2(rec.laborPerUnit || 0),
          r2(rec.overheadPerUnit || 0),
          r2(rec.extraPerUnit || 0),
          total,
          price,
          profit,
          price > 0 ? r2(profit / price * 100) : 0
        ]);
      }
      return { title: "\u062A\u0641\u0635\u064A\u0644 \u062A\u0643\u0644\u0641\u0629 \u0643\u0644 \u0645\u0646\u062A\u062C", head: ["\u0627\u0644\u0645\u0646\u062A\u062C", "\u0627\u0644\u0648\u0635\u0641\u0629", "\u062E\u0627\u0645\u0627\u062A", "\u0639\u0645\u0627\u0644\u0629", "\u0645\u0635\u0627\u0631\u064A\u0641", "\u0623\u062E\u0631\u0649", "\u0627\u0644\u062A\u0643\u0644\u0641\u0629", "\u0633\u0639\u0631 \u0627\u0644\u0628\u064A\u0639", "\u0627\u0644\u0631\u0628\u062D", "\u0627\u0644\u0647\u0627\u0645\u0634 %"], rows };
    };
    REPORTS.receivables_aging = () => {
      const d2 = doc();
      const todayMs = Date.now();
      const rows = d2.customers.map((c) => {
        const bal = biz2.customerBalance(c.id);
        if (bal <= 0) return null;
        const sales = d2.sales.filter((x) => x.customerId === c.id).sort((a, b) => (a.date || "").localeCompare(b.date || ""));
        let credit = d2.payments.filter((p) => p.type === "customer" && p.partyId === c.id).reduce((a, p) => a + p.amount, 0);
        credit += d2.saleReturns.filter((r) => r.customerId === c.id).reduce((a, r) => a + r.total, 0);
        let d30 = 0, d60 = 0, d90 = 0, over = 0;
        for (const s of sales) {
          let unpaid = r2(s.total - (Number(s.paid) || 0));
          if (unpaid <= 0) continue;
          const use = Math.min(credit, unpaid);
          credit = r2(credit - use);
          unpaid = r2(unpaid - use);
          if (unpaid <= 0) continue;
          const age = Math.floor((todayMs - new Date(s.date).getTime()) / 864e5);
          if (age <= 30) d30 += unpaid;
          else if (age <= 60) d60 += unpaid;
          else if (age <= 90) d90 += unpaid;
          else over += unpaid;
        }
        return [c.name, c.phone || "", r2(bal), r2(d30), r2(d60), r2(d90), r2(over)];
      }).filter(Boolean).sort((a, b) => b[2] - a[2]);
      return { title: "\u0623\u0639\u0645\u0627\u0631 \u0627\u0644\u0645\u062F\u064A\u0648\u0646\u064A\u0627\u062A", head: ["\u0627\u0644\u0639\u0645\u064A\u0644", "\u0627\u0644\u062A\u0644\u064A\u0641\u0648\u0646", "\u0627\u0644\u0625\u062C\u0645\u0627\u0644\u064A", "\u062D\u062A\u0649 \u0663\u0660 \u064A\u0648\u0645", "\u0663\u0661-\u0666\u0660", "\u0666\u0661-\u0669\u0660", "\u0623\u0643\u062B\u0631 \u0645\u0646 \u0669\u0660"], rows, totals: sumRows(rows, [2, 3, 4, 5, 6]) };
    };
    function sumRows(rows, idx) {
      const out = rows[0] ? rows[0].map((_, i) => idx.includes(i) ? 0 : "") : [];
      for (const r of rows) for (const i of idx) out[i] = r2((Number(out[i]) || 0) + (Number(r[i]) || 0));
      if (out.length) out[0] = "\u0627\u0644\u0625\u062C\u0645\u0627\u0644\u064A";
      return out;
    }
    var REPORT_LIST = [
      ["sales_daily", "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0627\u0644\u064A\u0648\u0645\u064A\u0629"],
      ["sales_monthly", "\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0627\u0644\u0634\u0647\u0631\u064A\u0629"],
      ["sales_list", "\u0641\u0648\u0627\u062A\u064A\u0631 \u0627\u0644\u0628\u064A\u0639"],
      ["purchases", "\u0627\u0644\u0645\u0634\u062A\u0631\u064A\u0627\u062A"],
      ["stock_move", "\u062D\u0631\u0643\u0629 \u0627\u0644\u0645\u062E\u0632\u0648\u0646"],
      ["raw_balance", "\u0623\u0631\u0635\u062F\u0629 \u0627\u0644\u062E\u0627\u0645\u0627\u062A"],
      ["finished_balance", "\u0623\u0631\u0635\u062F\u0629 \u0627\u0644\u0645\u0646\u062A\u062C\u0627\u062A \u0627\u0644\u0646\u0647\u0627\u0626\u064A\u0629"],
      ["production", "\u0627\u0644\u0625\u0646\u062A\u0627\u062C"],
      ["consumption", "\u0627\u0633\u062A\u0647\u0644\u0627\u0643 \u0627\u0644\u062E\u0627\u0645\u0627\u062A"],
      ["waste", "\u0627\u0644\u0647\u0627\u0644\u0643 \u0648\u0627\u0644\u0641\u0627\u0642\u062F"],
      ["product_cost", "\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u0645\u0646\u062A\u062C\u0627\u062A"],
      ["profit_product", "\u0627\u0644\u0631\u0628\u062D \u0644\u0643\u0644 \u0645\u0646\u062A\u062C"],
      ["pnl", "\u0627\u0644\u0623\u0631\u0628\u0627\u062D \u0648\u0627\u0644\u062E\u0633\u0627\u0626\u0631"],
      ["product_cost_detail", "\u062A\u0641\u0635\u064A\u0644 \u062A\u0643\u0644\u0641\u0629 \u0643\u0644 \u0645\u0646\u062A\u062C"],
      ["receivables_aging", "\u0623\u0639\u0645\u0627\u0631 \u0627\u0644\u0645\u062F\u064A\u0648\u0646\u064A\u0627\u062A"],
      ["expenses", "\u0627\u0644\u0645\u0635\u0631\u0648\u0641\u0627\u062A"],
      ["customers_debts", "\u0627\u0644\u0639\u0645\u0644\u0627\u0621 \u0648\u0627\u0644\u0645\u062F\u064A\u0648\u0646\u064A\u0627\u062A"],
      ["suppliers_payables", "\u0627\u0644\u0645\u0648\u0631\u062F\u0648\u0646 \u0648\u0627\u0644\u0645\u0633\u062A\u062D\u0642\u0627\u062A"],
      ["treasury_flow", "\u0627\u0644\u062E\u0632\u064A\u0646\u0629 \u0648\u0627\u0644\u062A\u062F\u0641\u0642\u0627\u062A"],
      ["price_compare", "\u0645\u0642\u0627\u0631\u0646\u0629 \u0623\u0633\u0639\u0627\u0631 \u0627\u0644\u0634\u0631\u0627\u0621"],
      ["production_vs_sale", "\u062A\u0643\u0644\u0641\u0629 \u0627\u0644\u0625\u0646\u062A\u0627\u062C \u0645\u0642\u0627\u0628\u0644 \u0627\u0644\u0628\u064A\u0639"],
      ["production_detail", "\u062D\u0631\u0643\u0629 \u0623\u0648\u0627\u0645\u0631 \u0627\u0644\u0625\u0646\u062A\u0627\u062C"],
      ["employees_wages", "\u0627\u0644\u0645\u0648\u0638\u0641\u0648\u0646 \u0648\u0627\u0644\u0623\u062C\u0648\u0631"],
      ["partners", "\u062D\u0633\u0627\u0628\u0627\u062A \u0627\u0644\u0634\u0631\u0643\u0627\u0621"]
    ];
    function run(key, params) {
      const fn = REPORTS[key];
      if (!fn) throw new Error("\u062A\u0642\u0631\u064A\u0631 \u063A\u064A\u0631 \u0645\u0639\u0631\u0648\u0641");
      return fn(params || {});
    }
    function dashboard(from, to) {
      const d2 = doc();
      const sales = salesRows(from, to);
      const pur = purchaseRows(from, to);
      const exp = expenseRows(from, to);
      const salesTotal = r2(sales.reduce((a, s) => a + s.total, 0));
      const cogs = r2(sales.reduce((a, s) => a + s.costTotal, 0));
      const expenses = r2(exp.reduce((a, e) => a + e.amount, 0));
      const today = day((/* @__PURE__ */ new Date()).toISOString());
      return {
        salesTotal,
        cogs,
        grossProfit: r2(salesTotal - cogs),
        expenses,
        netProfit: r2(salesTotal - cogs - expenses),
        purchasesTotal: r2(pur.reduce((a, p) => a + p.total, 0)),
        treasury: biz2.treasuryBalance(),
        stockValueRaw: r2(d2.items.filter((i) => i.kind === "raw").reduce((a, i) => a + (i.stockValue || 0), 0)),
        stockValueFinished: r2(d2.items.filter((i) => i.kind === "finished").reduce((a, i) => a + (i.stockValue || 0), 0)),
        products: d2.items.filter((i) => i.kind === "finished").length,
        customersDebt: r2(d2.customers.reduce((a, c) => a + biz2.customerBalance(c.id), 0)),
        suppliersDue: r2(d2.suppliers.reduce((a, s) => a + biz2.supplierBalance(s.id), 0)),
        todaySales: r2(d2.sales.filter((s) => day(s.date) === today).reduce((a, s) => a + s.total, 0)),
        todayPurchases: r2(d2.purchases.filter((p) => day(p.date) === today).reduce((a, p) => a + p.total, 0)),
        todayExpenses: r2(d2.expenses.filter((e) => day(e.date) === today).reduce((a, e) => a + e.amount, 0)),
        lowStock: d2.items.filter((i) => i.kind === "raw" && i.qty <= (i.minQty || 0)).map((i) => ({ id: i.id, name: i.name, qty: i.qty, minQty: i.minQty || 0, unit: i.unit })),
        recentPurchases: d2.purchases.slice(0, 5).map((p) => ({ no: p.no, date: p.date, supplierName: p.supplierName, total: p.total })),
        recentProduction: d2.production.slice(0, 5).map((p) => ({ no: p.no, date: p.date, productName: p.productName, actualQty: p.actualQty, unitCost: p.unitCost })),
        recentSales: d2.sales.slice(0, 5).map((s) => ({ no: s.no, date: s.date, customerName: s.customerName, total: s.total })),
        counts: { items: d2.items.length, suppliers: d2.suppliers.length, customers: d2.customers.length },
        series: (() => {
          const out = [];
          for (let i = 6; i >= 0; i--) {
            const day2 = new Date(Date.now() - i * 864e5).toISOString().slice(0, 10);
            out.push({ day: day2, total: r2(d2.sales.filter((s) => day2 === (s.date || "").slice(0, 10)).reduce((a, s) => a + s.total, 0)) });
          }
          return out;
        })(),
        topProducts: (() => {
          const map = /* @__PURE__ */ new Map();
          for (const s of sales) for (const l of s.lines) {
            const cur = map.get(l.itemId) || { name: l.itemName, qty: 0, total: 0, cost: 0 };
            cur.qty += l.qty;
            cur.total += l.lineTotal;
            cur.cost += l.cost;
            map.set(l.itemId, cur);
          }
          return [...map.values()].sort((a, b) => b.total - b.cost - (a.total - a.cost)).slice(0, 5).map((x) => ({ name: x.name, qty: r3(x.qty), total: r2(x.total), profit: r2(x.total - x.cost) }));
        })(),
        overdue: d2.customers.map((c) => ({ name: c.name, balance: biz2.customerBalance(c.id) })).filter((x) => x.balance > 0).sort((a, b) => b.balance - a.balance).slice(0, 5)
      };
    }
    module2.exports = { REPORTS, REPORT_LIST, run, dashboard };
  }
});

// lib/excel.js
var require_excel = __commonJS({
  "lib/excel.js"(exports2, module2) {
    "use strict";
    var XLSX = require("xlsx");
    function build(sheets) {
      const wb = XLSX.utils.book_new();
      for (const s of sheets) {
        const aoa = [];
        if (s.title) {
          aoa.push([s.title]);
          aoa.push([]);
        }
        if (s.meta) s.meta.forEach((m) => aoa.push([m]));
        if (s.meta) aoa.push([]);
        aoa.push(s.header);
        (s.rows || []).forEach((r) => aoa.push(r));
        if (s.totals) {
          aoa.push([]);
          aoa.push(s.totals);
        }
        const ws = XLSX.utils.aoa_to_sheet(aoa);
        ws["!cols"] = s.header.map((h, i) => ({ wch: Math.max(12, String(h).length + 4) }));
        XLSX.utils.book_append_sheet(wb, ws, (s.name || "Sheet1").slice(0, 30));
      }
      return XLSX.write(wb, { type: "buffer", bookType: "xlsx" });
    }
    function parse(buffer) {
      const wb = XLSX.read(buffer, { type: "buffer" });
      const out = {};
      for (const name of wb.SheetNames) {
        const rows = XLSX.utils.sheet_to_json(wb.Sheets[name], { defval: "" });
        out[name] = rows;
      }
      return out;
    }
    function firstSheetRows(buffer) {
      const wb = XLSX.read(buffer, { type: "buffer" });
      const ws = wb.Sheets[wb.SheetNames[0]];
      return XLSX.utils.sheet_to_json(ws, { defval: "", raw: false });
    }
    module2.exports = { build, parse, firstSheetRows, XLSX };
  }
});

// server.js
var express = require("express");
var path = require("path");
var crypto = require("crypto");
var fs = require("fs");
var dbm = require_db();
var st = require_stock();
var biz = require_biz();
var rep = require_reports();
var excel = require_excel();
var app = express();
var PORT = process.env.PORT || 3e3;
var HOST = process.env.HOST || "0.0.0.0";
app.use(express.json({ limit: "60mb" }));
app.use(express.static(__dirname));
var sessions = /* @__PURE__ */ new Map();
function parseCookies(req) {
  const h = req.headers.cookie || "";
  const out = {};
  h.split(";").forEach((p) => {
    const i = p.indexOf("=");
    if (i > 0) out[p.slice(0, i).trim()] = decodeURIComponent(p.slice(i + 1).trim());
  });
  return out;
}
function currentUser(req) {
  const sid = parseCookies(req).sid;
  if (!sid) return null;
  return sessions.get(sid) || null;
}
function auth(req, res, next) {
  if (!currentUser(req)) return res.status(401).json({ error: "\u064A\u062C\u0628 \u062A\u0633\u062C\u064A\u0644 \u0627\u0644\u062F\u062E\u0648\u0644" });
  next();
}
var d = () => dbm.load();
var wrap = (fn) => (req, res) => {
  try {
    fn(req, res);
  } catch (e) {
    res.status(400).json({ error: e.message || String(e) });
  }
};
app.post("/api/setup", async (req, res) => {
  try {
    const doc = d();
    if (doc.settings.setupDone) throw new Error("\u062A\u0645 \u0625\u0639\u062F\u0627\u062F \u0627\u0644\u0628\u0631\u0646\u0627\u0645\u062C \u0628\u0627\u0644\u0641\u0639\u0644");
    const { companyName, password } = req.body || {};
    if (!password || String(password).length < 4) throw new Error("\u0643\u0644\u0645\u0629 \u0627\u0644\u0645\u0631\u0648\u0631 \u064A\u062C\u0628 \u0623\u0646 \u062A\u0643\u0648\u0646 \u0664 \u0623\u062D\u0631\u0641 \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644");
    doc.settings.companyName = companyName || "";
    doc.settings.setupDone = true;
    const h = dbm.hashPassword(password);
    doc.auth = h;
    await dbm.flush();
    const sid = crypto.randomBytes(16).toString("hex");
    sessions.set(sid, { ts: Date.now() });
    res.setHeader("Set-Cookie", `sid=${sid}; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800`);
    res.json({ ok: true });
  } catch (e) {
    res.status(400).json({ error: e.message || String(e) });
  }
});
app.post("/api/login", wrap((req, res) => {
  const doc = d();
  if (!doc.settings.setupDone) return res.status(400).json({ error: "\u0644\u0645 \u064A\u062A\u0645 \u0625\u0639\u062F\u0627\u062F \u0627\u0644\u0628\u0631\u0646\u0627\u0645\u062C \u0628\u0639\u062F", needSetup: true });
  if (!dbm.checkPassword((req.body || {}).password)) return res.status(401).json({ error: "\u0643\u0644\u0645\u0629 \u0627\u0644\u0645\u0631\u0648\u0631 \u063A\u064A\u0631 \u0635\u062D\u064A\u062D\u0629" });
  const sid = crypto.randomBytes(16).toString("hex");
  sessions.set(sid, { ts: Date.now() });
  res.setHeader("Set-Cookie", `sid=${sid}; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800`);
  res.json({ ok: true });
}));
app.post("/api/logout", (req, res) => {
  const sid = parseCookies(req).sid;
  if (sid) sessions.delete(sid);
  res.setHeader("Set-Cookie", "sid=; Path=/; Max-Age=0");
  res.json({ ok: true });
});
app.get("/api/me", (req, res) => {
  const doc = d();
  res.json({ loggedIn: !!currentUser(req), setupDone: !!doc.settings.setupDone, companyName: doc.settings.companyName });
});
app.get("/api/bootstrap", auth, (req, res) => {
  const doc = d();
  res.json({
    settings: { ...doc.settings, hasPassword: !!doc.auth.hash },
    items: doc.items,
    suppliers: doc.suppliers,
    customers: doc.customers,
    reportList: rep.REPORT_LIST,
    counts: {
      purchases: doc.purchases.length,
      sales: doc.sales.length,
      production: doc.production.length,
      movements: doc.movements.length,
      expenses: doc.expenses.length,
      payments: doc.payments.length
    }
  });
});
app.post("/api/items", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  if (!b.name || !String(b.name).trim()) throw new Error("\u0627\u0643\u062A\u0628 \u0627\u0633\u0645 \u0627\u0644\u0635\u0646\u0641");
  const kind = b.kind === "finished" ? "finished" : "raw";
  const item = {
    id: dbm.newId(),
    code: b.code || "",
    name: String(b.name).trim(),
    kind,
    unit: b.unit || (kind === "finished" ? "\u0643\u0631\u062A\u0648\u0646\u0629" : "\u0643\u062C\u0645"),
    minQty: Number(b.minQty) || 0,
    unitsPerCarton: Number(b.unitsPerCarton) || 0,
    salePrice: kind === "finished" ? Number(b.salePrice) || 0 : 0,
    qty: 0,
    avgCost: 0,
    stockValue: 0,
    batches: [],
    notes: b.notes || "",
    active: true,
    createdAt: (/* @__PURE__ */ new Date()).toISOString()
  };
  doc.items.push(item);
  if (Number(b.openingQty) > 0) {
    const cost = Number(b.openingCost) || 0;
    st.addBatch(item, { qty: Number(b.openingQty), unitPrice: cost, date: (/* @__PURE__ */ new Date()).toISOString(), refType: "opening", refId: item.id, note: "\u0631\u0635\u064A\u062F \u0627\u0641\u062A\u062A\u0627\u062D\u064A" });
    st.movement({ itemId: item.id, kind: "adjust", qty: Number(b.openingQty), unitCost: cost, refType: "opening", refId: item.id, note: "\u0631\u0635\u064A\u062F \u0627\u0641\u062A\u062A\u0627\u062D\u064A" });
  }
  dbm.audit("item.create", item.name);
  dbm.save();
  res.json(item);
}));
app.put("/api/items/:id", auth, wrap((req, res) => {
  const doc = d();
  const item = doc.items.find((i) => i.id === req.params.id);
  if (!item) throw new Error("\u0627\u0644\u0635\u0646\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  const b = req.body || {};
  if (b.name !== void 0) item.name = String(b.name).trim();
  if (b.code !== void 0) item.code = b.code;
  if (b.unit !== void 0) item.unit = b.unit;
  if (b.minQty !== void 0) item.minQty = Number(b.minQty) || 0;
  if (b.salePrice !== void 0 && item.kind === "finished") item.salePrice = Number(b.salePrice) || 0;
  if (b.unitsPerCarton !== void 0) item.unitsPerCarton = Number(b.unitsPerCarton) || 0;
  if (b.notes !== void 0) item.notes = b.notes;
  if (b.active !== void 0) item.active = !!b.active;
  dbm.audit("item.update", item.name);
  dbm.save();
  res.json(item);
}));
app.delete("/api/items/:id", auth, wrap((req, res) => {
  const doc = d();
  const item = doc.items.find((i) => i.id === req.params.id);
  if (!item) throw new Error("\u0627\u0644\u0635\u0646\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  const used = doc.movements.some((m) => m.itemId === item.id && m.refType !== "opening");
  if (used) throw new Error("\u0644\u0627 \u064A\u0645\u0643\u0646 \u062D\u0630\u0641 \u0635\u0646\u0641 \u0644\u0647 \u062D\u0631\u0643\u0627\u062A. \u0623\u0648\u0642\u0641\u0647 \u0628\u062F\u0644\u0627\u064B \u0645\u0646 \u062D\u0630\u0641\u0647.");
  doc.items = doc.items.filter((i) => i.id !== item.id);
  dbm.audit("item.delete", item.name);
  dbm.save();
  res.json({ ok: true });
}));
function partyRoutes(kind) {
  const coll = kind === "supplier" ? "suppliers" : "customers";
  app.post(`/api/${coll}`, auth, wrap((req, res) => {
    const doc = d();
    const b = req.body || {};
    if (!b.name || !String(b.name).trim()) throw new Error("\u0627\u0643\u062A\u0628 \u0627\u0644\u0627\u0633\u0645");
    const p = {
      id: dbm.newId(),
      name: String(b.name).trim(),
      phone: b.phone || "",
      address: b.address || "",
      notes: b.notes || "",
      opening: Number(b.opening) || 0,
      active: true,
      createdAt: (/* @__PURE__ */ new Date()).toISOString()
    };
    doc[coll].push(p);
    dbm.audit(coll + ".create", p.name);
    dbm.save();
    res.json(p);
  }));
  app.put(`/api/${coll}/:id`, auth, wrap((req, res) => {
    const doc = d();
    const p = doc[coll].find((x) => x.id === req.params.id);
    if (!p) throw new Error("\u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
    for (const k of ["name", "phone", "address", "notes"]) if (req.body[k] !== void 0) p[k] = req.body[k];
    if (req.body.opening !== void 0) p.opening = Number(req.body.opening) || 0;
    dbm.save();
    res.json(p);
  }));
  app.delete(`/api/${coll}/:id`, auth, wrap((req, res) => {
    const doc = d();
    const p = doc[coll].find((x) => x.id === req.params.id);
    if (!p) throw new Error("\u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
    const used = kind === "supplier" ? doc.purchases.some((x) => x.supplierId === p.id) : doc.sales.some((x) => x.customerId === p.id);
    if (used) throw new Error("\u0644\u0627 \u064A\u0645\u0643\u0646 \u062D\u0630\u0641 \u0637\u0631\u0641 \u0644\u0647 \u062A\u0639\u0627\u0645\u0644\u0627\u062A");
    doc[coll] = doc[coll].filter((x) => x.id !== p.id);
    dbm.save();
    res.json({ ok: true });
  }));
}
partyRoutes("supplier");
partyRoutes("customer");
app.get("/api/purchases/returns", auth, (req, res) => res.json(d().purchaseReturns || []));
app.get("/api/purchases", auth, (req, res) => {
  const doc = d();
  const limit = Math.min(Number(req.query.limit) || 100, 500);
  const offset = Number(req.query.offset) || 0;
  const q = String(req.query.q || "").trim();
  let list = doc.purchases;
  if (q) list = list.filter((x) => (x.no || "").includes(q) || (x.supplierName || "").includes(q));
  const totals = {
    amount: biz.r2(list.reduce((a, x) => a + x.total, 0)),
    due: biz.r2(list.reduce((a, x) => a + (x.total - (x.paid || 0)), 0))
  };
  res.json({ items: list.slice(offset, offset + limit), count: list.length, offset, limit, totals });
});
app.get("/api/purchases/:id", auth, wrap((req, res) => {
  const p = d().purchases.find((x) => x.id === req.params.id);
  if (!p) throw new Error("\u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
  res.json(p);
}));
app.post("/api/purchases", auth, wrap((req, res) => {
  res.json(biz.savePurchase(req.body || {}));
}));
app.post("/api/purchases/returns", auth, wrap((req, res) => {
  res.json(biz.createPurchaseReturn(req.body || {}));
}));
app.put("/api/purchases/:id", auth, wrap((req, res) => {
  res.json(biz.updatePurchase(req.params.id, req.body || {}));
}));
app.delete("/api/purchases/:id", auth, wrap((req, res) => {
  const doc = d();
  const p = doc.purchases.find((x) => x.id === req.params.id);
  if (!p) throw new Error("\u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
  for (const l of p.lines) {
    const item = doc.items.find((i) => i.id === l.itemId);
    if (!item) continue;
    const b = (item.batches || []).find((b2) => b2.refId === p.id && b2.refType === "purchase");
    if (b && Math.abs(Number(b.remaining) - Number(b.qty)) > 1e-4) {
      throw new Error(`\u0644\u0627 \u064A\u0645\u0643\u0646 \u062D\u0630\u0641 \u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629: \u062E\u0627\u0645\u0627\u062A \xAB${item.name}\xBB \u0627\u0633\u062A\u064F\u062E\u062F\u0645\u062A \u0628\u0627\u0644\u0641\u0639\u0644. \u0633\u062C\u0651\u0644 \u062A\u0633\u0648\u064A\u0629 \u0628\u062F\u0644\u0627\u064B \u0645\u0646 \u0627\u0644\u062D\u0630\u0641.`);
    }
  }
  for (const l of p.lines) {
    const item = doc.items.find((i) => i.id === l.itemId);
    if (!item) continue;
    item.batches = (item.batches || []).filter((b) => !(b.refId === p.id && b.refType === "purchase"));
    st.recalc(item);
  }
  doc.movements = doc.movements.filter((m) => !(m.refId === p.id && m.refType === "purchase"));
  doc.treasury = doc.treasury.filter((t) => !(t.refId === p.id && t.refType === "purchase"));
  doc.purchases = doc.purchases.filter((x) => x.id !== p.id);
  dbm.audit("purchase.delete", p.no);
  dbm.save();
  res.json({ ok: true });
}));
app.get("/api/recipes", auth, (req, res) => {
  const list = d().recipes;
  res.json(req.query.productId ? list.filter((r) => r.productId === req.query.productId) : list);
});
app.post("/api/recipes", auth, wrap((req, res) => {
  res.json(biz.saveRecipe(req.body || {}));
}));
app.post("/api/production/preview", auth, wrap((req, res) => {
  res.json(biz.computeProduction(req.body || {}));
}));
app.get("/api/production", auth, (req, res) => res.json(d().production));
app.get("/api/production/:id", auth, wrap((req, res) => {
  const p = d().production.find((x) => x.id === req.params.id);
  if (!p) throw new Error("\u0623\u0645\u0631 \u0627\u0644\u0625\u0646\u062A\u0627\u062C \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  res.json(p);
}));
app.post("/api/production", auth, wrap((req, res) => {
  res.json(biz.createProduction(req.body || {}));
}));
app.get("/api/sales", auth, (req, res) => {
  const doc = d();
  const limit = Math.min(Number(req.query.limit) || 100, 500);
  const offset = Number(req.query.offset) || 0;
  const q = String(req.query.q || "").trim();
  let list = doc.sales;
  if (q) {
    list = list.filter((x) => (x.no || "").includes(q) || (x.customerName || "").includes(q) || x.lines.some((l) => (l.itemName || "").includes(q)));
  }
  const totals = {
    amount: biz.r2(list.reduce((a, x) => a + x.total, 0)),
    profit: biz.r2(list.reduce((a, x) => a + (x.profit || 0), 0)),
    due: biz.r2(list.reduce((a, x) => a + (x.total - (x.paid || 0)), 0))
  };
  res.json({ items: list.slice(offset, offset + limit), count: list.length, offset, limit, totals });
});
app.post("/api/sales", auth, wrap((req, res) => res.json(biz.createSale(req.body || {}))));
app.get("/api/sales/returns", auth, (req, res) => res.json(d().saleReturns));
app.post("/api/sales/returns", auth, wrap((req, res) => res.json(biz.createSaleReturn(req.body || {}))));
app.put("/api/sales/:id", auth, wrap((req, res) => {
  res.json(biz.updateSale({ ...req.body || {}, id: req.params.id }));
}));
app.get("/api/sales/:id", auth, wrap((req, res) => {
  const s = d().sales.find((x) => x.id === req.params.id);
  if (!s) throw new Error("\u0627\u0644\u0641\u0627\u062A\u0648\u0631\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
  res.json(s);
}));
app.get("/api/payments", auth, (req, res) => res.json(d().payments));
app.post("/api/payments", auth, wrap((req, res) => res.json(biz.createPayment(req.body || {}))));
app.delete("/api/payments/:id", auth, wrap((req, res) => res.json(biz.deletePayment(req.params.id))));
app.get("/api/alerts", auth, wrap((req, res) => res.json(biz.alerts(req.query.today))));
app.get("/api/expenses", auth, (req, res) => res.json(d().expenses));
app.post("/api/expenses", auth, wrap((req, res) => res.json(biz.createExpense(req.body || {}))));
app.put("/api/expenses/:id", auth, wrap((req, res) => {
  const doc = d();
  const e = doc.expenses.find((x) => x.id === req.params.id);
  if (!e) throw new Error("\u0627\u0644\u0645\u0635\u0631\u0648\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  const b = req.body || {};
  const before = { category: e.category, amount: e.amount, date: e.date, payee: e.payee, notes: e.notes };
  if (b.category) e.category = b.category;
  if (b.amount !== void 0 && Number(b.amount) > 0) e.amount = biz.r2(b.amount);
  if (b.date) e.date = new Date(b.date).toISOString();
  if (b.payee !== void 0) e.payee = b.payee;
  if (b.notes !== void 0) e.notes = b.notes;
  e.editedAt = (/* @__PURE__ */ new Date()).toISOString();
  const t = doc.treasury.find((t2) => t2.refType === "expense" && t2.refId === e.id);
  if (t) {
    t.amount = e.amount;
    t.date = e.date;
    t.reason = "\u0645\u0635\u0631\u0648\u0641: " + e.category;
    t.party = e.payee;
  }
  dbm.audit("expense.edit", `${e.no}: ${JSON.stringify(before)} \u2192 ${JSON.stringify({ category: e.category, amount: e.amount, date: e.date, payee: e.payee })}`);
  dbm.save();
  res.json(e);
}));
app.delete("/api/expenses/:id", auth, wrap((req, res) => {
  const doc = d();
  const e = doc.expenses.find((x) => x.id === req.params.id);
  if (!e) throw new Error("\u0627\u0644\u0645\u0635\u0631\u0648\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  doc.treasury = doc.treasury.filter((t) => !(t.refType === "expense" && t.refId === e.id));
  doc.expenses = doc.expenses.filter((x) => x.id !== e.id);
  dbm.audit("expense.delete", `${e.no} - ${e.category} - ${e.amount}`);
  dbm.save();
  res.json({ ok: true });
}));
app.get("/api/treasury", auth, (req, res) => res.json({ balance: biz.treasuryBalance(), list: d().treasury }));
app.post("/api/stock/adjust", auth, wrap((req, res) => res.json(biz.adjustStock(req.body || {}))));
app.get("/api/adjustments", auth, (req, res) => res.json(d().adjustments));
app.get("/api/movements", auth, (req, res) => {
  const { itemId, from, to } = req.query;
  const limit = Math.min(Number(req.query.limit) || 500, 2e3);
  const offset = Number(req.query.offset) || 0;
  let list = d().movements;
  if (itemId) list = list.filter((m) => m.itemId === itemId);
  if (from) list = list.filter((m) => (m.date || "").slice(0, 10) >= from);
  if (to) list = list.filter((m) => (m.date || "").slice(0, 10) <= to);
  list = list.slice().reverse();
  res.json({ items: list.slice(offset, offset + limit), count: list.length, offset, limit });
});
function customerStatement(id) {
  const doc = d();
  const c = doc.customers.find((x) => x.id === id);
  if (!c) throw new Error("\u0627\u0644\u0639\u0645\u064A\u0644 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  const rows = [];
  if (Number(c.opening)) rows.push({ date: "", type: "\u0631\u0635\u064A\u062F \u0627\u0641\u062A\u062A\u0627\u062D\u064A", ref: "", debit: Number(c.opening), credit: 0 });
  for (const s of doc.sales.filter((x) => x.customerId === c.id)) {
    rows.push({ date: s.date, type: "\u0641\u0627\u062A\u0648\u0631\u0629 \u0628\u064A\u0639", ref: s.no, debit: s.total, credit: s.paid });
  }
  for (const r of doc.saleReturns.filter((x) => x.customerId === c.id)) {
    rows.push({ date: r.date, type: "\u0645\u0631\u062A\u062C\u0639", ref: r.no, debit: 0, credit: r.total });
  }
  for (const pay of doc.payments.filter((x) => x.type === "customer" && x.partyId === c.id)) {
    rows.push({ date: pay.date, type: "\u062A\u062D\u0635\u064A\u0644", ref: pay.no, debit: 0, credit: pay.amount });
  }
  rows.sort((a, b) => (a.date || "").localeCompare(b.date || ""));
  let bal = 0;
  for (const r of rows) {
    bal = Math.round((bal + r.debit - r.credit) * 100) / 100;
    r.balance = bal;
  }
  const lastPayment = doc.payments.filter((x) => x.type === "customer" && x.partyId === c.id).map((x) => x.date).sort().pop() || null;
  return { party: c, rows, balance: bal, lastPayment };
}
function supplierStatement(id) {
  const doc = d();
  const sup = doc.suppliers.find((x) => x.id === id);
  if (!sup) throw new Error("\u0627\u0644\u0645\u0648\u0631\u062F \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  const rows = [];
  if (Number(sup.opening)) rows.push({ date: "", type: "\u0631\u0635\u064A\u062F \u0627\u0641\u062A\u062A\u0627\u062D\u064A", ref: "", debit: 0, credit: Number(sup.opening) });
  for (const pu of doc.purchases.filter((x) => x.supplierId === sup.id)) {
    rows.push({ date: pu.date, type: "\u0641\u0627\u062A\u0648\u0631\u0629 \u0634\u0631\u0627\u0621", ref: pu.no, debit: pu.paid, credit: pu.total });
  }
  for (const r of (doc.purchaseReturns || []).filter((x) => x.supplierId === sup.id)) {
    rows.push({ date: r.date, type: "\u0645\u0631\u062A\u062C\u0639 \u0645\u0634\u062A\u0631\u064A\u0627\u062A", ref: r.no, debit: r.total, credit: 0 });
  }
  for (const pay of doc.payments.filter((x) => x.type === "supplier" && x.partyId === sup.id)) {
    rows.push({ date: pay.date, type: "\u0633\u062F\u0627\u062F", ref: pay.no, debit: pay.amount, credit: 0 });
  }
  rows.sort((a, b) => (a.date || "").localeCompare(b.date || ""));
  let bal = 0;
  for (const r of rows) {
    bal = Math.round((bal + r.credit - r.debit) * 100) / 100;
    r.balance = bal;
  }
  const lastPayment = doc.payments.filter((x) => x.type === "supplier" && x.partyId === sup.id).map((x) => x.date).sort().pop() || null;
  return { party: sup, rows, balance: bal, lastPayment };
}
app.get("/api/export/statement/:type/:id", auth, wrap((req, res) => {
  const st2 = req.params.type === "supplier" ? supplierStatement(req.params.id) : customerStatement(req.params.id);
  const rows = st2.rows.map((r) => [r.date ? String(r.date).slice(0, 10) : "", r.type, r.ref, r.debit, r.credit, r.balance]);
  const buf = excel.build([{
    name: "\u0643\u0634\u0641 \u062D\u0633\u0627\u0628",
    title: "\u0643\u0634\u0641 \u062D\u0633\u0627\u0628 " + (req.params.type === "supplier" ? "\u0645\u0648\u0631\u062F: " : "\u0639\u0645\u064A\u0644: ") + st2.party.name,
    meta: ["\u062A\u0627\u0631\u064A\u062E \u0627\u0644\u0637\u0628\u0627\u0639\u0629 " + (/* @__PURE__ */ new Date()).toISOString().slice(0, 10)],
    header: ["\u0627\u0644\u062A\u0627\u0631\u064A\u062E", "\u0627\u0644\u0628\u064A\u0627\u0646", "\u0627\u0644\u0645\u0633\u062A\u0646\u062F", "\u0645\u062F\u064A\u0646", "\u062F\u0627\u0626\u0646", "\u0627\u0644\u0631\u0635\u064A\u062F"],
    rows,
    totals: ["", "", "\u0627\u0644\u0631\u0635\u064A\u062F", "", "", st2.balance]
  }]);
  res.setHeader("Content-Type", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");
  res.setHeader("Content-Disposition", `attachment; filename="statement-${encodeURIComponent(st2.party.name)}.xlsx"`);
  res.send(buf);
}));
app.get("/api/statements/customer/:id", auth, wrap((req, res) => {
  res.json(customerStatement(req.params.id));
}));
app.get("/api/statements/supplier/:id", auth, wrap((req, res) => {
  res.json(supplierStatement(req.params.id));
}));
app.get("/api/dashboard", auth, (req, res) => {
  res.json(rep.dashboard(req.query.from, req.query.to));
});
app.get("/api/reports/:key", auth, wrap((req, res) => {
  res.json(rep.run(req.params.key, { from: req.query.from, to: req.query.to, itemId: req.query.itemId }));
}));
app.get("/api/export/:key", auth, wrap((req, res) => {
  const data = rep.run(req.params.key, { from: req.query.from, to: req.query.to, itemId: req.query.itemId });
  const buf = excel.build([{ name: data.title.slice(0, 28), title: data.title, meta: ["\u0645\u0646 " + (req.query.from || "-") + " \u0625\u0644\u0649 " + (req.query.to || "-")], header: data.head, rows: data.rows, totals: data.totals }]);
  res.setHeader("Content-Type", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");
  res.setHeader("Content-Disposition", `attachment; filename="report-${req.params.key}.xlsx"`);
  res.send(buf);
}));
app.post("/api/settings", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  for (const k of ["companyName", "companyPhone", "companyAddress", "currency", "invoiceNote", "backupDir"]) {
    if (b[k] !== void 0) doc.settings[k] = b[k];
  }
  if (b.costingMethod) doc.settings.costingMethod = b.costingMethod === "fifo" ? "fifo" : "wavg";
  if (b.allowNegativeStock !== void 0) doc.settings.allowNegativeStock = !!b.allowNegativeStock;
  if (b.lowStockDefault !== void 0) doc.settings.lowStockDefault = Number(b.lowStockDefault) || 0;
  if (b.backupKeep !== void 0) doc.settings.backupKeep = Number(b.backupKeep) || 40;
  if (b.payrollDay !== void 0) doc.settings.payrollDay = Math.min(28, Math.max(1, Number(b.payrollDay) || 28));
  dbm.audit("settings.update", "");
  dbm.save();
  res.json(doc.settings);
}));
app.post("/api/password", auth, async (req, res) => {
  try {
    const doc = d();
    const { oldPassword, newPassword } = req.body || {};
    if (!dbm.checkPassword(oldPassword)) throw new Error("\u0643\u0644\u0645\u0629 \u0627\u0644\u0645\u0631\u0648\u0631 \u0627\u0644\u062D\u0627\u0644\u064A\u0629 \u063A\u064A\u0631 \u0635\u062D\u064A\u062D\u0629");
    if (!newPassword || String(newPassword).length < 4) throw new Error("\u0643\u0644\u0645\u0629 \u0627\u0644\u0645\u0631\u0648\u0631 \u0627\u0644\u062C\u062F\u064A\u062F\u0629 \u0642\u0635\u064A\u0631\u0629");
    doc.auth = dbm.hashPassword(newPassword);
    await dbm.flush();
    res.json({ ok: true });
  } catch (e) {
    res.status(400).json({ error: e.message || String(e) });
  }
});
app.get("/api/backups", auth, async (req, res) => {
  try {
    res.json(await dbm.listBackups());
  } catch (e) {
    res.status(400).json({ error: e.message });
  }
});
app.post("/api/backup", auth, async (req, res) => {
  try {
    const made = await dbm.backup("manual");
    res.json({ made, lastBackupAt: d().settings.lastBackupAt });
  } catch (e) {
    res.status(400).json({ error: e.message });
  }
});
app.post("/api/restore", auth, async (req, res) => {
  try {
    const { id, content } = req.body || {};
    await dbm.restoreFrom({ id, content });
    res.json({ ok: true });
  } catch (e) {
    res.status(400).json({ error: e.message });
  }
});
app.get("/api/export/db", auth, async (req, res) => {
  await dbm.flush();
  const stamp = (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Content-Disposition", `attachment; filename="erp-backup-${stamp}.json"`);
  res.send(JSON.stringify(d(), null, 1));
});
app.get("/api/health", (req, res) => {
  res.json({ ok: true, storage: dbm.isDb() ? "postgres" : "file", items: d().items.length, at: (/* @__PURE__ */ new Date()).toISOString() });
});
app.get("/api/audit", auth, (req, res) => res.json(d().audit.slice(0, 300)));
app.get("/api/employees", auth, (req, res) => res.json(d().employees));
app.post("/api/employees", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  if (!b.name) throw new Error("\u0627\u0643\u062A\u0628 \u0627\u0633\u0645 \u0627\u0644\u0645\u0648\u0638\u0641");
  const e = {
    id: dbm.newId(),
    name: b.name,
    phone: b.phone || "",
    job: b.job || "",
    startDate: b.startDate || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10),
    wageType: b.wageType === "monthly" ? "monthly" : "daily",
    wage: Number(b.wage) || 0,
    notes: b.notes || "",
    active: true
  };
  doc.employees.push(e);
  dbm.audit("employee.create", e.name);
  dbm.save();
  res.json(e);
}));
app.put("/api/employees/:id", auth, wrap((req, res) => {
  const doc = d();
  const e = doc.employees.find((x) => x.id === req.params.id);
  if (!e) throw new Error("\u0627\u0644\u0645\u0648\u0638\u0641 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  for (const k of ["name", "phone", "job", "startDate", "notes"]) if (req.body[k] !== void 0) e[k] = req.body[k];
  if (req.body.wageType) e.wageType = req.body.wageType === "monthly" ? "monthly" : "daily";
  if (req.body.wage !== void 0) e.wage = Number(req.body.wage) || 0;
  if (req.body.active !== void 0) e.active = !!req.body.active;
  dbm.save();
  res.json(e);
}));
app.get("/api/attendance", auth, (req, res) => res.json(d().attendance));
app.get("/api/attendance/month", auth, wrap((req, res) => {
  const doc = d();
  const month = req.query.month || (/* @__PURE__ */ new Date()).toISOString().slice(0, 7);
  const [y, m] = month.split("-").map(Number);
  const daysInMonth = new Date(y, m, 0).getDate();
  const days = [];
  for (let i = 1; i <= daysInMonth; i++) days.push(`${month}-${String(i).padStart(2, "0")}`);
  const map = {};
  for (const a of doc.attendance) {
    if (!a.date || a.date.slice(0, 7) !== month) continue;
    map[a.employeeId] = map[a.employeeId] || {};
    map[a.employeeId][a.date] = a.status;
  }
  res.json({ month, days, employees: doc.employees.filter((e) => e.active !== false), map });
}));
app.post("/api/attendance", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  const emp = doc.employees.find((x) => x.id === b.employeeId);
  if (!emp) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0645\u0648\u0638\u0641");
  const date = b.date || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
  const status = ["present", "absent", "leave", "half"].includes(b.status) ? b.status : "present";
  const existing = doc.attendance.find((a) => a.employeeId === emp.id && a.date === date);
  if (existing) {
    existing.status = status;
  } else doc.attendance.push({ id: dbm.newId(), employeeId: emp.id, employeeName: emp.name, date, status });
  dbm.save();
  res.json({ ok: true });
}));
app.get("/api/payrolls", auth, (req, res) => res.json(d().payrolls));
app.post("/api/payrolls", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  const emp = doc.employees.find((x) => x.id === b.employeeId);
  if (!emp) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0645\u0648\u0638\u0641");
  const days = Number(b.days) || 0;
  const gross = emp.wageType === "daily" ? biz.r2(emp.wage * days) : biz.r2(emp.wage);
  const bonuses = biz.r2(b.bonuses || 0);
  const deductions = biz.r2(b.deductions || 0);
  const advances = biz.r2(b.advances || 0);
  const net = biz.r2(gross + bonuses - deductions - advances);
  const paid = Math.min(biz.r2(b.paid || 0), Math.max(net, 0));
  const p = {
    id: dbm.newId(),
    no: dbm.nextNumber("payroll"),
    date: b.date || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10),
    employeeId: emp.id,
    employeeName: emp.name,
    periodFrom: b.periodFrom || null,
    periodTo: b.periodTo || null,
    days,
    wage: emp.wage,
    wageType: emp.wageType,
    gross,
    bonuses,
    deductions,
    advances,
    net,
    paid,
    remaining: biz.r2(net - paid),
    notes: b.notes || ""
  };
  doc.payrolls.unshift(p);
  if (paid > 0) biz.treasury({ date: p.date, dir: "out", amount: paid, reason: "\u062A\u0635\u0641\u064A\u0629 \u0623\u062C\u0648\u0631", party: emp.name, refType: "payroll", refId: p.id, refNo: p.no });
  dbm.audit("payroll.create", emp.name + " " + net);
  dbm.save();
  res.json(p);
}));
app.get("/api/partners", auth, (req, res) => {
  const doc = d();
  res.json(doc.partners.map((p) => {
    const moves = doc.partnerMoves.filter((m) => m.partnerId === p.id);
    const capital = biz.r2(moves.filter((m) => m.type === "capital").reduce((a, m) => a + m.amount, 0));
    const withdraw = biz.r2(moves.filter((m) => m.type === "withdraw").reduce((a, m) => a + m.amount, 0));
    const distributed = biz.r2(moves.filter((m) => m.type === "distribution").reduce((a, m) => a + m.amount, 0));
    return { ...p, capital, withdraw, distributed, balance: biz.r2(capital - withdraw - distributed) };
  }));
});
app.post("/api/partners", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  if (!b.name) throw new Error("\u0627\u0643\u062A\u0628 \u0627\u0633\u0645 \u0627\u0644\u0634\u0631\u064A\u0643");
  const p = { id: dbm.newId(), name: b.name, phone: b.phone || "", share: Number(b.share) || 0, notes: b.notes || "" };
  doc.partners.push(p);
  dbm.save();
  res.json(p);
}));
app.put("/api/partners/:id", auth, wrap((req, res) => {
  const doc = d();
  const p = doc.partners.find((x) => x.id === req.params.id);
  if (!p) throw new Error("\u0627\u0644\u0634\u0631\u064A\u0643 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  for (const k of ["name", "phone", "notes"]) if (req.body[k] !== void 0) p[k] = req.body[k];
  if (req.body.share !== void 0) p.share = Number(req.body.share) || 0;
  dbm.save();
  res.json(p);
}));
app.get("/api/partner-moves", auth, (req, res) => res.json(d().partnerMoves));
app.get("/api/partners/distributions", auth, (req, res) => res.json(d().distributions || []));
app.post("/api/partners/distribute", auth, wrap((req, res) => {
  const doc = d();
  doc.distributions = doc.distributions || [];
  const from = req.body.from || (/* @__PURE__ */ new Date()).toISOString().slice(0, 7) + "-01";
  const to = req.body.to || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
  if (String(from) > String(to)) throw new Error("\u062A\u0627\u0631\u064A\u062E \u0627\u0644\u0628\u062F\u0627\u064A\u0629 \u0628\u0639\u062F \u062A\u0627\u0631\u064A\u062E \u0627\u0644\u0646\u0647\u0627\u064A\u0629");
  const overlap = doc.distributions.find((b) => !(String(to) < b.from || String(from) > b.to));
  if (overlap) {
    throw new Error(`\u0627\u0644\u0641\u062A\u0631\u0629 ${from} \u2192 ${to} \u0645\u062A\u062F\u0627\u062E\u0644\u0629 \u0645\u0639 \u062A\u0648\u0632\u064A\u0639 \u0633\u0627\u0628\u0642 (${overlap.from} \u2192 ${overlap.to}). \u0645\u0645\u0646\u0648\u0639 \u062A\u0648\u0632\u064A\u0639 \u0646\u0641\u0633 \u0627\u0644\u0631\u0628\u062D \u0645\u0631\u062A\u064A\u0646 \u2014 \u0627\u062E\u062A\u0631 \u0641\u062A\u0631\u0629 \u063A\u064A\u0631 \u0645\u062A\u062F\u0627\u062E\u0644\u0629.`);
  }
  const partners = doc.partners.filter((x) => Number(x.share) > 0);
  if (!partners.length) throw new Error("\u062D\u062F\u062F \u0646\u0633\u0628 \u0627\u0644\u0634\u0631\u0643\u0627\u0621 \u0623\u0648\u0644\u0627\u064B");
  const dash = rep.dashboard(from, to);
  const profit = biz.r2(dash.netProfit);
  if (!(profit > 0)) throw new Error(`\u0644\u0627 \u064A\u0648\u062C\u062F \u0631\u0628\u062D \u0641\u064A \u0627\u0644\u0641\u062A\u0631\u0629 ${from} \u2192 ${to} (\u0635\u0627\u0641\u064A ${profit}). \u0631\u0627\u062C\u0639 \u0627\u0644\u0623\u0631\u0628\u0627\u062D \u0648\u0627\u0644\u062E\u0633\u0627\u0626\u0631 \u0623\u0648\u0644\u0627\u064B.`);
  const totalShare = partners.reduce((a, x) => a + Number(x.share), 0);
  const batch = {
    id: dbm.newId(),
    from,
    to,
    profit,
    totalShare,
    moves: [],
    status: "recognized",
    createdAt: (/* @__PURE__ */ new Date()).toISOString(),
    paidAt: null,
    paidTotal: 0
  };
  for (const partner of partners) {
    const amount = biz.r2(profit * Number(partner.share) / totalShare);
    if (amount <= 0) continue;
    const m = {
      id: dbm.newId(),
      date: to,
      partnerId: partner.id,
      partnerName: partner.name,
      type: "distribution",
      amount,
      paid: 0,
      paidAt: null,
      batchId: batch.id,
      notes: `\u0627\u0633\u062A\u062D\u0642\u0627\u0642 \u062A\u0648\u0632\u064A\u0639 \u0623\u0631\u0628\u0627\u062D ${from} \u2192 ${to} (\u0646\u0633\u0628\u0629 ${partner.share}%)`
    };
    doc.partnerMoves.unshift(m);
    batch.moves.push({ id: m.id, partnerId: partner.id, partnerName: partner.name, share: partner.share, amount });
  }
  doc.distributions.unshift(batch);
  dbm.audit("partner.distribute", `${from} \u2192 ${to}: \u0631\u0628\u062D ${profit} \u0639\u0644\u0649 ${batch.moves.length} \u0634\u0631\u064A\u0643 (\u0627\u0633\u062A\u062D\u0642\u0627\u0642 \u0641\u0642\u0637\u060C \u0628\u062F\u0648\u0646 \u0635\u0631\u0641 \u0646\u0642\u062F\u064A\u0629)`);
  dbm.save();
  res.json(batch);
}));
app.post("/api/partners/distributions/:id/pay", auth, wrap((req, res) => {
  const doc = d();
  const batch = (doc.distributions || []).find((b) => b.id === req.params.id);
  if (!batch) throw new Error("\u0627\u0644\u062A\u0648\u0632\u064A\u0639 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F");
  if (batch.paidAt) throw new Error(`\u0647\u0630\u0627 \u0627\u0644\u062A\u0648\u0632\u064A\u0639 \u0635\u064F\u0631\u0641 \u0628\u0627\u0644\u0641\u0639\u0644 \u0628\u062A\u0627\u0631\u064A\u062E ${String(batch.paidAt).slice(0, 10)} \u2014 \u0644\u0627 \u064A\u0645\u0643\u0646 \u0635\u0631\u0641\u0647 \u0645\u0631\u062A\u064A\u0646.`);
  const date = req.body.date || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
  let total = 0;
  for (const line of batch.moves) {
    const m = doc.partnerMoves.find((x) => x.id === line.id);
    if (!m || m.paid) continue;
    m.paid = m.amount;
    m.paidAt = date;
    biz.treasury({
      date,
      dir: "out",
      amount: m.amount,
      reason: "\u0635\u0631\u0641 \u062A\u0648\u0632\u064A\u0639 \u0623\u0631\u0628\u0627\u062D",
      party: m.partnerName,
      refType: "partner",
      refId: m.id,
      refNo: ""
    });
    total = biz.r2(total + m.amount);
  }
  batch.paidAt = date;
  batch.status = "paid";
  batch.paidTotal = total;
  dbm.audit("partner.distribute.pay", `${batch.from} \u2192 ${batch.to}: \u0635\u0631\u0641 \u0646\u0642\u062F\u064A ${total}`);
  dbm.save();
  res.json(batch);
}));
app.post("/api/partner-moves", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  const p = doc.partners.find((x) => x.id === b.partnerId);
  if (!p) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0634\u0631\u064A\u0643");
  const amount = biz.r2(b.amount);
  if (!(amount > 0)) throw new Error("\u0623\u062F\u062E\u0644 \u0645\u0628\u0644\u063A\u0627\u064B \u0635\u062D\u064A\u062D\u0627\u064B");
  const type = ["capital", "withdraw", "distribution"].includes(b.type) ? b.type : "capital";
  const m = {
    id: dbm.newId(),
    date: b.date || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10),
    partnerId: p.id,
    partnerName: p.name,
    type,
    amount,
    notes: b.notes || ""
  };
  doc.partnerMoves.unshift(m);
  const reason = type === "capital" ? "\u0645\u0633\u0627\u0647\u0645\u0629 \u0634\u0631\u064A\u0643" : type === "withdraw" ? "\u0633\u062D\u0628 \u0634\u0631\u064A\u0643" : "\u062A\u0648\u0632\u064A\u0639 \u0623\u0631\u0628\u0627\u062D";
  biz.treasury({ date: m.date, dir: type === "capital" ? "in" : "out", amount, reason, party: p.name, refType: "partner", refId: m.id });
  dbm.save();
  res.json(m);
}));
function sheetRows(content) {
  const buf = Buffer.from(content, "base64");
  const parsed = excel.firstSheetRows(buf);
  if (!Array.isArray(parsed) || !parsed.length) throw new Error("\u0627\u0644\u0645\u0644\u0641 \u0641\u0627\u0636\u064A \u0623\u0648 \u063A\u064A\u0631 \u0645\u0642\u0631\u0648\u0621");
  return parsed;
}
app.post("/api/import/items", auth, wrap((req, res) => {
  const doc = d();
  const rows = sheetRows((req.body || {}).content);
  const out = { added: 0, skipped: 0, errors: [] };
  for (const r of rows) {
    const name = String(r["\u0627\u0644\u0627\u0633\u0645"] || r["name"] || r["\u0627\u0644\u0635\u0646\u0641"] || "").trim();
    if (!name) {
      out.skipped++;
      continue;
    }
    if (doc.items.some((i) => i.name === name)) {
      out.skipped++;
      continue;
    }
    const kind = String(r["\u0627\u0644\u0646\u0648\u0639"] || r["kind"] || "").includes("\u0645\u0646\u062A\u062C") ? "finished" : "raw";
    const item = {
      id: dbm.newId(),
      code: String(r["\u0627\u0644\u0643\u0648\u062F"] || ""),
      name,
      kind,
      unit: String(r["\u0627\u0644\u0648\u062D\u062F\u0629"] || (kind === "finished" ? "\u0643\u0631\u062A\u0648\u0646\u0629" : "\u0643\u062C\u0645")),
      minQty: Number(r["\u062D\u062F \u0627\u0644\u0637\u0644\u0628"] || 0) || 0,
      salePrice: Number(r["\u0633\u0639\u0631 \u0627\u0644\u0628\u064A\u0639"] || 0) || 0,
      qty: 0,
      avgCost: 0,
      stockValue: 0,
      batches: [],
      notes: "",
      active: true
    };
    doc.items.push(item);
    const q = Number(r["\u0627\u0644\u0631\u0635\u064A\u062F"] || r["\u0627\u0644\u0643\u0645\u064A\u0629"] || 0) || 0;
    const c = Number(r["\u0627\u0644\u062A\u0643\u0644\u0641\u0629"] || 0) || 0;
    if (q > 0) {
      st.addBatch(item, { qty: q, unitPrice: c, date: (/* @__PURE__ */ new Date()).toISOString(), refType: "opening", refId: item.id, note: "\u0627\u0633\u062A\u064A\u0631\u0627\u062F" });
      st.movement({ itemId: item.id, kind: "adjust", qty: q, unitCost: c, refType: "opening", refId: item.id, note: "\u0631\u0635\u064A\u062F \u0627\u0641\u062A\u062A\u0627\u062D\u064A \u0645\u0646 Excel" });
    }
    out.added++;
  }
  dbm.audit("import.items", out.added + " \u0635\u0646\u0641");
  dbm.save();
  res.json(out);
}));
app.post("/api/import/customers", auth, wrap((req, res) => {
  const doc = d();
  const rows = sheetRows((req.body || {}).content);
  const out = { added: 0, skipped: 0 };
  for (const r of rows) {
    const name = String(r["\u0627\u0644\u0627\u0633\u0645"] || r["name"] || r["\u0627\u0644\u0639\u0645\u064A\u0644"] || "").trim();
    if (!name) {
      out.skipped++;
      continue;
    }
    if (doc.customers.some((c) => c.name === name)) {
      out.skipped++;
      continue;
    }
    doc.customers.push({
      id: dbm.newId(),
      name,
      phone: String(r["\u0627\u0644\u062A\u0644\u064A\u0641\u0648\u0646"] || r["phone"] || ""),
      address: String(r["\u0627\u0644\u0639\u0646\u0648\u0627\u0646"] || ""),
      notes: "",
      opening: Number(r["\u0631\u0635\u064A\u062F \u0627\u0641\u062A\u062A\u0627\u062D\u064A"] || r["\u0627\u0644\u0645\u062F\u064A\u0648\u0646\u064A\u0629"] || 0) || 0,
      active: true
    });
    out.added++;
  }
  dbm.audit("import.customers", out.added + " \u0639\u0645\u064A\u0644");
  dbm.save();
  res.json(out);
}));
app.get("/api/followups", auth, (req, res) => {
  const doc = d();
  const todayStr = (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
  const list = doc.followups.map((f) => ({ ...f, due: f.dueDate ? f.dueDate.slice(0, 10) : "", overdue: !!(f.dueDate && f.dueDate.slice(0, 10) < todayStr && f.state !== "done") }));
  const idle = doc.customers.map((c) => {
    const sales = doc.sales.filter((s) => s.customerId === c.id);
    const last = sales.map((s) => s.date).sort().pop();
    const days = last ? Math.floor((Date.now() - new Date(last).getTime()) / 864e5) : null;
    return { id: c.id, name: c.name, phone: c.phone || "", lastPurchase: last || null, days };
  }).filter((x) => x.days === null || x.days >= 30).sort((a, b) => (b.days || 999) - (a.days || 999));
  res.json({ list, idle, today: todayStr });
});
app.post("/api/followups", auth, wrap((req, res) => {
  const doc = d();
  const b = req.body || {};
  const c = doc.customers.find((x) => x.id === b.customerId);
  if (!c) throw new Error("\u0627\u062E\u062A\u0631 \u0627\u0644\u0639\u0645\u064A\u0644");
  const f = {
    id: dbm.newId(),
    customerId: c.id,
    customerName: c.name,
    dueDate: b.dueDate || (/* @__PURE__ */ new Date()).toISOString().slice(0, 10),
    state: b.state || "todo",
    note: b.notes || b.note || "",
    createdAt: (/* @__PURE__ */ new Date()).toISOString()
  };
  doc.followups.unshift(f);
  dbm.save();
  res.json(f);
}));
app.put("/api/followups/:id", auth, wrap((req, res) => {
  const doc = d();
  const f = doc.followups.find((x) => x.id === req.params.id);
  if (!f) throw new Error("\u0627\u0644\u0645\u062A\u0627\u0628\u0639\u0629 \u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F\u0629");
  for (const k of ["dueDate", "state", "note"]) if (req.body[k] !== void 0) f[k] = req.body[k];
  dbm.save();
  res.json(f);
}));
app.delete("/api/followups/:id", auth, wrap((req, res) => {
  const doc = d();
  doc.followups = doc.followups.filter((x) => x.id !== req.params.id);
  dbm.save();
  res.json({ ok: true });
}));
app.get("/api/search", auth, wrap((req, res) => {
  const doc = d();
  const q = String(req.query.q || "").trim().toLowerCase();
  if (q.length < 2) return res.json({ empty: true });
  const hit = (v) => String(v || "").toLowerCase().includes(q);
  res.json({
    customers: doc.customers.filter((c) => hit(c.name) || hit(c.phone)).slice(0, 6).map((c) => ({ id: c.id, name: c.name, phone: c.phone })),
    suppliers: doc.suppliers.filter((c) => hit(c.name) || hit(c.phone)).slice(0, 6).map((c) => ({ id: c.id, name: c.name })),
    items: doc.items.filter((i) => hit(i.name) || hit(i.code)).slice(0, 6).map((i) => ({ id: i.id, name: i.name, kind: i.kind })),
    sales: doc.sales.filter((s) => hit(s.no) || hit(s.customerName)).slice(0, 6).map((s) => ({ id: s.id, no: s.no, name: s.customerName, total: s.total, date: s.date })),
    purchases: doc.purchases.filter((s) => hit(s.no) || hit(s.supplierName)).slice(0, 6).map((s) => ({ id: s.id, no: s.no, name: s.supplierName, total: s.total, date: s.date })),
    production: doc.production.filter((s) => hit(s.no) || hit(s.productName)).slice(0, 6).map((s) => ({ id: s.id, no: s.no, name: s.productName, date: s.date })),
    movements: doc.movements.filter((m) => hit(m.itemName) && hit(m.refNo || m.itemName)).slice(0, 6).map((m) => ({ itemId: m.itemId, name: m.itemName, date: m.date, qty: m.qty }))
  });
}));
async function main() {
  await dbm.init();
  setInterval(() => {
    dbm.backup("auto").catch(() => {
    });
  }, 6 * 60 * 60 * 1e3);
  process.on("SIGINT", async () => {
    try {
      await dbm.flush();
    } catch (e) {
    }
    process.exit(0);
  });
  process.on("SIGTERM", async () => {
    try {
      await dbm.flush();
    } catch (e) {
    }
    process.exit(0);
  });
  app.listen(PORT, HOST, () => {
    console.log("\u0646\u0638\u0627\u0645 \u0625\u062F\u0627\u0631\u0629 \u0627\u0644\u0645\u0634\u0631\u0648\u0639 \u064A\u0639\u0645\u0644 \u0639\u0644\u0649 http://" + HOST + ":" + PORT);
  });
}
main().catch((e) => {
  console.error("failed to start", e);
  process.exit(1);
});
