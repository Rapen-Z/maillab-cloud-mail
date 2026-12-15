// D1-compatible client that proxies every query to the server-side SQLite API.
// Enabled when the worker has DB_API_URL configured (database moved off Cloudflare D1
// to /opt/cloud-mail-db on our own server).
//
// Implements the subset of the D1Database API that cloud-mail + drizzle-orm/d1 use:
// prepare(sql).bind(...).all()/run()/raw()/first() and batch([...]).

function encodeParam(v) {
	if (v === undefined || v === null) return null;
	if (typeof v === 'boolean') return v ? 1 : 0;
	if (typeof v === 'number' || typeof v === 'string') return v;
	if (typeof v === 'bigint') return Number(v);
	if (v instanceof Uint8Array || v instanceof ArrayBuffer) {
		const bytes = v instanceof Uint8Array ? v : new Uint8Array(v);
		let s = '';
		for (let i = 0; i < bytes.length; i += 0x8000) {
			s += String.fromCharCode.apply(null, bytes.subarray(i, i + 0x8000));
		}
		return { __b64: btoa(s) };
	}
	return String(v);
}

function decodeValue(v) {
	if (v && typeof v === 'object' && typeof v.__b64 === 'string') {
		const bin = atob(v.__b64);
		const out = new Uint8Array(bin.length);
		for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
		return out;
	}
	return v;
}

function toObjects(res) {
	const cols = res.columns || [];
	if (!cols.length) return [];
	const rows = res.rows || [];
	const out = new Array(rows.length);
	for (let i = 0; i < rows.length; i++) {
		const row = rows[i];
		const o = {};
		for (let j = 0; j < cols.length; j++) o[cols[j]] = decodeValue(row[j]);
		out[i] = o;
	}
	return out;
}

function d1Result(res) {
	const rows = res.rows || [];
	const changes = Number(res.changes || 0);
	return {
		results: toObjects(res),
		success: res.success !== false,
		meta: {
			changes,
			last_row_id: Number(res.last_row_id || 0),
			duration: 0,
			rows_read: rows.length,
			rows_written: changes,
			size_after: 0,
			changed_db: changes > 0,
		},
	};
}

class HttpStatement {
	constructor(db, sql, params = []) {
		this.db = db;
		this.sql = sql;
		this.params = params;
	}

	bind(...params) {
		return new HttpStatement(this.db, this.sql, params);
	}

	async _exec() {
		const res = await this.db._call('/query', {
			sql: this.sql,
			params: this.params.map(encodeParam),
		});
		if (res.success === false) throw new Error(res.error || 'd1-http query failed');
		return res;
	}

	async all() {
		return d1Result(await this._exec());
	}

	async run() {
		const r = await this.all();
		return { success: true, meta: r.meta };
	}

	async raw({ columnNames = false } = {}) {
		const res = await this._exec();
		const cols = res.columns || [];
		const rows = (res.rows || []).map((row) => row.map(decodeValue));
		return columnNames ? [cols, ...rows] : rows;
	}

	async first(column) {
		const { results } = await this.all();
		if (!results.length) return null;
		return column ? (results[0][column] ?? null) : results[0];
	}
}

class HttpD1 {
	constructor(env) {
		this.base = String(env.DB_API_URL || '').replace(/\/+$/, '');
		this.token = env.DB_API_TOKEN;
	}

	prepare(sql) {
		return new HttpStatement(this, sql);
	}

	async batch(statements) {
		const list = Array.isArray(statements) ? statements : [];
		const res = await this._call('/batch', {
			statements: list.map((s) => ({
				sql: s.sql,
				params: (s.params || []).map(encodeParam),
			})),
		});
		if (res.success === false) throw new Error(res.error || 'd1-http batch failed');
		return (res.results || []).map(d1Result);
	}

	async exec(sql) {
		const res = await this._call('/exec', { sql });
		if (res.success === false) throw new Error(res.error || 'd1-http exec failed');
		return { count: 1, duration: 0 };
	}

	async _call(path, body) {
		const resp = await fetch(this.base + path, {
			method: 'POST',
			headers: {
				'content-type': 'application/json',
				authorization: 'Bearer ' + this.token,
			},
			body: JSON.stringify(body),
		});
		if (!resp.ok) {
			const text = await resp.text();
			throw new Error(`d1-http ${path} ${resp.status}: ${text.slice(0, 200)}`);
		}
		return await resp.json();
	}
}

const cache = new WeakMap();

export function makeHttpD1(env) {
	let db = cache.get(env);
	if (!db) {
		db = new HttpD1(env);
		cache.set(env, db);
	}
	return db;
}

// Returns an env proxy whose `db` binding talks to the server-side SQLite API.
// Falls back to the original env (D1 binding) when DB_API_URL is not configured.
export function withRemoteDb(env) {
	if (!env || !env.DB_API_URL || !env.DB_API_TOKEN) return env;
	const db = makeHttpD1(env);
	return new Proxy(env, {
		get(target, prop) {
			if (prop === 'db') return db;
			const v = target[prop];
			return typeof v === 'function' ? v.bind(target) : v;
		},
	});
}
