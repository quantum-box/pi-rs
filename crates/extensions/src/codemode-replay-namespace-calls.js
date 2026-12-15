((pendingJson) => {
    const allowed = new Set(__catalog.map(tool => tool.name));
    const hasTool = allowed.has.bind(allowed);
    const pendingPrefixes = JSON.parse(pendingJson).map(name => name + "__");
    const matchesPending = pendingPrefixes.some.bind(pendingPrefixes);
    const startsWith = Function.call.bind(String.prototype.startsWith);
    const pending = new Map();
    const get = pending.get.bind(pending);
    const set = pending.set.bind(pending);
    const remove = pending.delete.bind(pending);
    const define = Object.defineProperty;
    const makePromise = Promise;
    const error = Error;
    let queued = [];
    let outstanding = 0;
    let issued = 0;

    const call = (name, argumentsJson) => {
        if (typeof name !== "string" || typeof argumentsJson !== "string"
            || (!hasTool(name) && !matchesPending(prefix => startsWith(name, prefix) && name.length > prefix.length)))
            return '{"ok":false,"error":"This tool or its arguments are not callable from a script"}';
        if (outstanding >= 256)
            return '{"ok":false,"error":"Code Mode has more than 256 outstanding calls"}';
        outstanding++;
        const id = ++issued;
        define(queued, queued.length, { value: [name, argumentsJson] });
        return new makePromise(resolve => set(id, resolve));
    };
    Object.defineProperty(globalThis, "__call_tool", { value: call, writable: false, configurable: false });

    return {
        take() {
            const calls = queued;
            queued = [];
            return calls;
        },
        deliver(id, value) {
            const resolve = get(id);
            if (resolve === undefined) throw new error("Code Mode delivered an unknown call");
            remove(id);
            outstanding--;
            resolve(value);
        },
    };
});
