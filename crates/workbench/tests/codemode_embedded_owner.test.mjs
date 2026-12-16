// Run with node --test crates/workbench/tests/codemode_embedded_owner.test.mjs.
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

function fixture(state, { ancestorConnecting = false } = {}) {
    const startup = ancestorConnecting ? foreign : [...foreign, ancestor];
    const pending = state === "registered" ? [] : [owner];
    if (ancestorConnecting) pending.push(parent);
    const catalog = state === "connecting" ? startup : [
        ...startup,
        ...own.map(tool => state === "arrived" ? { ...tool, arrived: true } : tool),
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
            } else if (selected === owner && !flat) {
                await ready.promise;
                tool = own.find(item => item.name === name);
                if (!tool && !exact) tool = own.find(item => item.preRegistrationName === name);
            }
            assert.ok(tool, JSON.stringify(calls.at(-1)));
            return JSON.stringify({ ok: true, value: { owner: tool.namespace, name: tool.name, args: JSON.parse(args) } });
        },
        async __discover(operation, args) {
            discoveries.push({ operation, args: JSON.parse(args) });
            assert.equal(operation, "namespace");
            assert.deepEqual(JSON.parse(args), [owner]);
            await ready.promise;
            const arrivals = state === "registered" ? [] : own;
            return JSON.stringify({
                ok: true,
                value: { name: owner, tools: own.map(({ name }) => ({ name })) },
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

for (const state of ["arrived", "registered"]) {
    test(state + " members use the same owner and old names before discovery", async () => {
        const { run, discoveries } = fixture(state);
        run("const scope = tools[" + JSON.stringify(owner) + "];");
        result(await run("scope.ping({})"), owner, owner + "__ping");
        await checkMembers(run);
        assert.deepEqual(discoveries, []);
    });
}
