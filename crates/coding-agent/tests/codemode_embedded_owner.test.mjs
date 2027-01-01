// Run with node --test crates/coding-agent/tests/codemode_embedded_owner.test.mjs.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { createContext, Script, runInContext } from "node:vm";

const bootstrap = new Script(readFileSync(
    process.env.PI_CODEMODE_BOOTSTRAP ?? new URL("../../extensions/src/codemode-bootstrap.js", import.meta.url),
    "utf8",
), { filename: "codemode-bootstrap.js" });

const owner = "mcp__docs__v2__items";
const parent = "mcp__docs";
const lookupOwner = owner + "__lookup";
const legacyOwner = owner + "__toString";
const methods = ["call", "bind", "apply"];
const declaration = (namespace, member, original) => ({
    name: namespace + "__" + member,
    namespace,
    ...(original === undefined ? {} : { preRegistrationName: namespace + "__" + original }),
});
const renamedChildren = methods.map((method, index) => declaration(
    owner, "toString__" + method + "__status_dead000" + index, "toString__" + method + "__status",
));
const foreign = [
    declaration(lookupOwner, "call"),
    ...methods.map(method => declaration(legacyOwner, method + "__status")),
];
const ancestor = declaration(parent, "v2__items__ping__status");
const own = [
    declaration(owner, "ping"),
    declaration(owner, "lookup"),
    declaration(owner, "lookup__status"),
    declaration(owner, "lookup__call_dead0000", "lookup__call"),
    ...renamedChildren,
];

function fixture(state, {
    ancestorConnecting = false, local = own, other = foreign, pendingAncestor = [],
    namespace = owner,
} = {}) {
    const startup = ancestorConnecting ? other : [...other, ancestor];
    const pending = state === "registered" ? [] : [namespace];
    if (ancestorConnecting) pending.push(parent);
    const catalog = state === "connecting" ? startup : [
        ...startup,
        ...local.map(tool => state === "arrived" ? { ...tool, arrived: true } : tool),
    ];
    const ready = Promise.withResolvers();
    if (state !== "connecting") ready.resolve();
    const calls = [];
    const discoveries = [];
    const context = createContext({
        __catalog: catalog,
        __initial_store: {},
        __pending_namespaces: pending,
        __call_model_operation() {
            assert.fail("unexpected model operation");
        },
        async __call_tool(name, args, selected = null, flat = false, exact = false) {
            calls.push({ name, args: JSON.parse(args), selected, flat, exact });
            let tool;
            if (selected === null) {
                tool = catalog.find(item => item.name === name && !item.arrived);
            } else if (selected === namespace && !flat) {
                await ready.promise;
                tool = local.find(item => item.name === name);
                if (!tool && !exact) tool = local.find(item => item.preRegistrationName === name);
            } else if (flat && pendingAncestor.length > 0) {
                await ready.promise;
                const candidates = [...local, ...pendingAncestor];
                const matches = candidates.filter(item => item.name === name || item.preRegistrationName === name);
                if (new Set(matches.map(item => item.namespace)).size > 1) {
                    return JSON.stringify({ ok: false, error: "ambiguous tool " + name });
                }
                tool = matches.find(item => item.name === name);
            }
            assert.ok(tool, JSON.stringify(calls.at(-1)));
            return JSON.stringify({ ok: true, value: { owner: tool.namespace, name: tool.name, args: JSON.parse(args) } });
        },
        async __discover(operation, args) {
            discoveries.push({ operation, args: JSON.parse(args) });
            assert.equal(operation, "namespace");
            assert.deepEqual(JSON.parse(args), [namespace]);
            await ready.promise;
            const arrivals = state === "registered" ? [] : local;
            return JSON.stringify({
                ok: true,
                value: { name: namespace, tools: local.map(({ name }) => ({ name })) },
                publishedOwners: Object.fromEntries(arrivals.map(tool => [tool.name, tool.namespace])),
                publishedOriginalNames: Object.fromEntries(arrivals
                    .filter(tool => tool.preRegistrationName)
                    .map(tool => [tool.name, tool.preRegistrationName])),
                withdrawnRegistered: [],
            });
        },
    });
    bootstrap.runInContext(context);
    return { run: code => runInContext(code, context), release: ready.resolve, calls, discoveries };
}

function result(value, expectedOwner, expectedName, args = {}) {
    assert.deepEqual(structuredClone(value), { owner: expectedOwner, name: expectedName, args });
}

async function checkMembers(run) {
    for (const [index, method] of methods.entries()) {
        const published = renamedChildren[index].name;
        const oldMember = "toString__" + method + "__status";
        const oldKey = owner + "__" + oldMember;
        result(await run("scope.toString." + method + ".status({})"), owner, published);
        result(await run("scope[" + JSON.stringify(oldMember) + "]({})"), owner, published);
        result(await run("tools[" + JSON.stringify(published) + "]({})"), owner, published);
        result(await run("tools[" + JSON.stringify(oldKey) + "]({})"), legacyOwner, oldKey);
        assert.equal(run("scope.lookup." + method + " === Function.prototype." + method), true);
    }
    assert.equal(run("scope.lookup.toString === Function.prototype.toString"), true);
    assert.equal(run("Object.hasOwn(scope, 'toString')"), false);
    assert.equal(run("Object.hasOwn(scope, 'toString__call__status')"), false);
    result(await run("scope.lookup.call(undefined, { via: 'call' })"), owner, owner + "__lookup", { via: "call" });
    result(await run("scope.lookup.bind(undefined, { via: 'bind' })()"), owner, owner + "__lookup", { via: "bind" });
    result(await run("scope.lookup.apply(undefined, [{ via: 'apply' }])"), owner, owner + "__lookup", { via: "apply" });
    result(await run("scope.lookup.status({})"), owner, owner + "__lookup__status");
    result(await run("scope.lookup__call({})"), owner, owner + "__lookup__call_dead0000");
    result(await run("tools[" + JSON.stringify(lookupOwner) + "]({})"), owner, lookupOwner);
    result(await run("tools[" + JSON.stringify(lookupOwner + "__call") + "]({})"), lookupOwner, lookupOwner + "__call");
    assert.equal(await run(`(async () => {
        for (const value of [scope, scope.toString, scope.toString.call, scope.lookup]) {
            if ((await value) !== value || value.then !== undefined || value.toJSON !== undefined ||
                JSON.stringify({value}) !== "{}") return false;
        }
        return true;
    })()`), true);
}

test("a registered ancestor path cannot intercept a pending member", async () => {
    const { run, calls, discoveries, release } = fixture("connecting");
    run("const scope = tools[" + JSON.stringify(owner) + "]; const ping = scope.ping; const legacy = scope.toString;");
    assert.deepEqual(calls, []);
    assert.deepEqual(discoveries, []);
    const firstCall = run("ping({})");
    const listing = run("describeNamespace(" + JSON.stringify(owner) + ")");
    assert.deepEqual(calls, [{ name: owner + "__ping", args: {}, selected: owner, flat: false, exact: false }]);
    assert.equal(discoveries.length, 1);
    release();
    result(await firstCall, owner, owner + "__ping");
    assert.equal((await listing).name, owner);
    assert.equal(run("Object.keys(scope).length"), 0);
    assert.equal(run("ALL_TOOLS.some(tool => tool.name === " + JSON.stringify(owner + "__ping") + ")"), false);
    result(await run("legacy.call.status({})"), owner, renamedChildren[0].name);
    await checkMembers(run);
    result(await run("tools[" + JSON.stringify(ancestor.name) + "]({})"), parent, ancestor.name);
});

test("an exact server key selects its owner while a shorter server is also pending", async () => {
    const { run, calls, release } = fixture("connecting", { ancestorConnecting: true });
    const firstCall = run("tools[" + JSON.stringify(owner) + "].ping({})");
    release();
    result(await firstCall, owner, owner + "__ping");
    assert.equal(calls[0].selected, owner);
    assert.equal(calls[0].flat, false);
});

test("unlisted overlapping pending servers keep both flat path spellings unresolved", async () => {
    const shorter = declaration(parent, "v2__items__up_date");
    const { run, calls, discoveries, release } = fixture("connecting", {
        ancestorConnecting: true,
        other: [],
        pendingAncestor: [shorter],
    });
    run(`const direct = tools["${owner}"];
        const mixed = tools["${parent}__v2"].items;
        const directCall = direct.up_date;
        const mixedCall = mixed.up_date;`);
    assert.equal(await run(`(async () => {
        for (const value of [direct, mixed, directCall, mixedCall]) {
            if ((await value) !== value || value.then !== undefined || value.toJSON !== undefined ||
                JSON.stringify({value}) !== "{}" || !String(value).startsWith("function ")) return false;
        }
        return true;
    })()`), true);
    assert.deepEqual(calls, []);
    assert.deepEqual(discoveries, []);

    release();
    for (const callee of ["directCall", "mixedCall"]) {
        result(await run(callee + "({})"), parent, shorter.name);
    }
    const expected = { name: shorter.name, args: {}, selected: owner, flat: true, exact: false };
    assert.deepEqual(calls, [expected, expected]);
});

for (const terminal of ["constructor", "toString"]) {
    test("an exact top-level namespace key can end in " + terminal, async () => {
        const namespace = owner + "__" + terminal;
        const shorterMember = "v2__items__" + terminal;
        const lookup = declaration(namespace, "lookup");
        const shared = declaration(namespace, "shared");
        const shortOnly = declaration(parent, shorterMember + "__short_only");
        const { run, calls, discoveries, release } = fixture("connecting", {
            ancestorConnecting: true,
            namespace,
            local: [lookup, shared],
            other: [],
            pendingAncestor: [
                declaration(parent, shorterMember),
                shortOnly,
                declaration(parent, shorterMember + "__shared_abcd1234", shorterMember + "__shared"),
            ],
        });

        run(`const scope = tools["${namespace}"]; const shared = scope.shared;`);
        for (const path of [
            `tools["${parent}__v2"]["items__${terminal}"]`,
            `tools.mcp.docs["${shorterMember}"]`,
        ]) {
            assert.throws(() => run(path + ".lookup"), /Ambiguous namespace/);
        }
        assert.deepEqual(calls, []);
        assert.deepEqual(discoveries, []);

        release();
        result(await run("scope({})"), parent, namespace);
        result(await run("scope.lookup({})"), namespace, lookup.name);
        result(await run("scope.short_only({})"), parent, shortOnly.name);
        await assert.rejects(run("shared({})"), /ambiguous tool/);
        assert.deepEqual(calls, [
            { name: namespace, args: {}, selected: parent, flat: true, exact: false },
            { name: lookup.name, args: {}, selected: namespace, flat: true, exact: false },
            { name: shortOnly.name, args: {}, selected: namespace, flat: true, exact: false },
            { name: shared.name, args: {}, selected: namespace, flat: true, exact: false },
        ]);

        await run(`describeNamespace("${namespace}")`);
        result(await run("shared({})"), namespace, shared.name);
        assert.deepEqual(calls.at(-1), {
            name: shared.name, args: {}, selected: namespace, flat: false, exact: true,
        });
    });
}

test("a callable pending prefix keeps inherited methods until a child is published", async () => {
    const namespace = parent + "__v2";
    const inherited = ["valueOf", "toString", "hasOwnProperty", "constructor"];
    const shorter = declaration(parent, "v2");
    const local = [...inherited, "lookup", "then", "toJSON"].map(member => declaration(namespace, member));
    const { run, calls, discoveries, release } = fixture("connecting", {
        ancestorConnecting: true,
        namespace,
        local,
        other: [],
        pendingAncestor: [shorter],
    });
    run(`const scope = tools["${namespace}"];`);
    assert.equal(await run(`(async () => {
        return (await scope) === scope && scope.then === undefined && scope.toJSON === undefined &&
            JSON.stringify({scope}) === "{}" && String(scope).startsWith("function ");
    })()`), true);
    for (const method of [...methods, ...inherited]) {
        assert.equal(run(`scope.${method} === Function.prototype.${method}`), true);
    }
    assert.equal(run("scope.lookup.valueOf === Object.prototype.valueOf"), true);
    assert.equal(run("scope.valueOf() === scope"), true);
    assert.deepEqual(calls, []);
    assert.deepEqual(discoveries, []);

    release();
    for (const member of [...inherited, "then", "toJSON"]) {
        const name = namespace + "__" + member;
        result(await run(`tools["${name}"]({})`), namespace, name);
    }
    for (const call of ["scope.call(undefined, {})", "scope.bind(undefined, {})()", "scope.apply(undefined, [{}])"]) {
        result(await run(call), parent, shorter.name);
    }
    assert.deepEqual(calls.map(({ flat, exact }) => [flat, exact]), Array(9).fill([true, false]));
    assert.deepEqual(discoveries, []);

    await run(`describeNamespace("${namespace}")`);
    for (const member of inherited) {
        const name = namespace + "__" + member;
        result(await run(`scope["${member}"]({})`), namespace, name);
        assert.deepEqual(calls.at(-1), { name, args: {}, selected: namespace, flat: false, exact: true });
    }
});

test("a callable pending prefix with no valueOf tool keeps its native method", async () => {
    const namespace = parent + "__v2";
    const { run, calls, discoveries, release } = fixture("connecting", {
        ancestorConnecting: true,
        namespace,
        local: [declaration(namespace, "lookup")],
        other: [],
        pendingAncestor: [declaration(parent, "v2")],
    });
    run(`const scope = tools["${namespace}"];`);
    assert.equal(run("scope.valueOf === Object.prototype.valueOf"), true);
    assert.equal(run("scope.valueOf() === scope"), true);
    assert.deepEqual(calls, []);
    assert.deepEqual(discoveries, []);

    release();
    await run(`describeNamespace("${namespace}")`);
    assert.equal(run("scope.valueOf() === scope"), true);
    assert.deepEqual(calls, []);
});

test("a standalone pending namespace can call inherited names before publication", async () => {
    const namespace = "mcp__archive__v2";
    const local = ["valueOf", "toString"].map(member => declaration(namespace, member));
    const { run, calls, discoveries, release } = fixture("connecting", {
        namespace,
        local,
        other: [],
    });
    run(`const scope = tools["${namespace}"]; const valueOf = scope.valueOf;`);
    assert.throws(() => run("scope({})"), /is a namespace/);
    assert.deepEqual(calls, []);
    assert.deepEqual(discoveries, []);

    release();
    result(await run("valueOf({})"), namespace, local[0].name);
    result(await run("scope.toString({})"), namespace, local[1].name);
    assert.deepEqual(calls, local.map(({ name }) => ({
        name, args: {}, selected: namespace, flat: false, exact: false,
    })));
    assert.deepEqual(discoveries, []);
});

test("a partial flat path cannot enter a registered embedded server", async () => {
    const { run, calls } = fixture("registered", { ancestorConnecting: true });
    assert.throws(() => run(`tools["${parent}__v2"].items.up_date`), /Ambiguous namespace/);
    assert.deepEqual(calls, []);
    result(await run(`tools["${owner}"].lookup.status({})`), owner, owner + "__lookup__status");
});

for (const state of ["arrived", "registered"]) {
    test(state + " members use the same owner and old names before discovery", async () => {
        const { run, discoveries } = fixture(state);
        run("const scope = tools[" + JSON.stringify(owner) + "];");
        result(await run("scope.ping({})"), owner, owner + "__ping");
        await checkMembers(run);
        assert.deepEqual(discoveries, []);
    });
}

test("a missing child stays in the selected owner even when a flat prefix can reach another server", async () => {
    const { run, calls, discoveries } = fixture("registered", {
        ancestorConnecting: true,
        local: [declaration(owner, "lookup")],
        other: [declaration(lookupOwner, "status")],
    });
    run("const scope = tools[" + JSON.stringify(owner) + "]; const lookup = scope.lookup;");
    for (const member of ["lookup.status", "scope.LOOKUP.status", "scope.lookup__status"]) {
        await assert.rejects(async () => run(member + "({})"), /No callable tool named|does not exist/);
        assert.deepEqual(calls, []);
        assert.deepEqual(discoveries, []);
    }
    result(await run("lookup.call(undefined, {})"), owner, lookupOwner);
    result(await run("tools[" + JSON.stringify(lookupOwner + "__status") + "]({})"), lookupOwner, lookupOwner + "__status");
    result(await run("tools[" + JSON.stringify(lookupOwner) + "].status({})"), lookupOwner, lookupOwner + "__status");
});

for (const state of ["arrived", "registered"]) {
    for (const probe of ["then", "toJSON"]) {
        test(state + " " + probe + " is callable by its full name without an implicit call", async () => {
            const { run, calls, discoveries } = fixture(state, { local: [declaration(owner, probe)] });
            const name = owner + "__" + probe;
            run("const scope = tools[" + JSON.stringify(owner) + "];");
            assert.equal(run("ALL_TOOLS.some(tool => tool.name === " + JSON.stringify(name) + ")"), true);
            // Check the property before awaiting the namespace so a thenable fails without hanging.
            if (probe === "then") {
                assert.equal(run("scope.then"), undefined);
                assert.equal(await run("(async () => (await scope) === scope)()"), true);
            } else {
                assert.equal(run("JSON.stringify({ scope })"), "{}");
                assert.equal(run("scope.toJSON"), undefined);
            }
            assert.equal(run("Object.hasOwn(scope, " + JSON.stringify(probe) + ")"), false);
            assert.deepEqual(calls, []);
            assert.deepEqual(discoveries, []);
            result(await run("tools[" + JSON.stringify(name) + "]({})"), owner, name);
        });
    }

    test(state + " coercion leaves explicit toString and valueOf calls available", async () => {
        const { run, calls, discoveries } = fixture(state, {
            local: ["toString", "valueOf", "group__toString"].map(member => declaration(owner, member)),
        });
        run("const scope = tools[" + JSON.stringify(owner) + "];");
        assert.match(run("String(scope)"), /function/);
        assert.equal(run("Number.isNaN(Number(scope))"), true);
        assert.match(run("String(scope.group)"), /function/);
        assert.deepEqual(calls, []);
        assert.deepEqual(discoveries, []);
        result(await run("scope.toString({})"), owner, owner + "__toString");
        result(await run("scope.valueOf({})"), owner, owner + "__valueOf");
        result(await run("scope.group.toString({})"), owner, owner + "__group__toString");
    });
}
