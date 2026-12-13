((pendingJson) => {
    const declared = globalThis.tools;
    const exact = __catalog.map(tool => tool.name);
    const comparable = name => name.toLowerCase().replace(/[^a-z0-9]/g, "");
    const segmentsOf = name => name.split("__").map(comparable);
    const startsWith = (name, prefix) => prefix.every((segment, index) => name[index] === segment);
    const tools = exact.map(name => ({ name, segments: segmentsOf(name) }));
    const names = new Map(exact.map(name => [declared[name], name]));
    const memberPrefixes = new Set();
    for (const { segments } of tools) {
        for (let count = 1; count < segments.length; count++)
            memberPrefixes.add(segments.slice(0, count).join("__"));
    }
    const pending = JSON.parse(pendingJson).map(name => ({ name, segments: segmentsOf(name) }));
    const cache = new Map();
    const ignored = name => name === "then" || name === "toJSON";
    const invoke = name => async (args = {}) => {
        const result = JSON.parse(await __call_tool(name, JSON.stringify(args)));
        if (!result.ok) throw new Error(result.error);
        return result.value;
    };

    function lookup(path) {
        if (cache.has(path)) return cache.get(path);
        const segments = segmentsOf(path);
        let leaf = declared[path];
        if (leaf === undefined) {
            const matching = tools.filter(tool => tool.segments.length === segments.length && startsWith(tool.segments, segments));
            if (matching.length === 1) leaf = declared[matching[0].name];
        }
        const canonical = names.get(leaf);
        if (canonical !== undefined && canonical !== path) return lookup(canonical);
        const hasMembers = memberPrefixes.has(segments.join("__"));
        let under;
        for (const namespace of pending) {
            if (segments.length > namespace.segments.length && startsWith(segments, namespace.segments)
                && (under === undefined || namespace.segments.length > under.segments.length)) under = namespace;
        }
        if (under === undefined && !hasMembers && !pending.some(namespace => startsWith(namespace.segments, segments)))
            return leaf;

        const name = under === undefined ? undefined :
            [under.name, ...path.split("__").slice(under.segments.length)].join("__");
        const target = leaf ?? (name !== undefined && !hasMembers ? invoke(name) : () => {
            throw new TypeError("tools." + path + " is a namespace. Call one of its tools.");
        });
        const value = new Proxy(target, {
            get(object, key, receiver) {
                if (typeof key !== "string" || ignored(key))
                    return Reflect.get(object, key, receiver);
                const own = Reflect.getOwnPropertyDescriptor(object, key);
                if (own && !own.configurable)
                    return Reflect.get(object, key, receiver);
                return lookup(path + "__" + key) ?? Reflect.get(object, key, receiver);
            },
        });
        cache.set(path, value);
        return value;
    }

    // A frozen property must expose its actual value through a Proxy. Install
    // callable namespace members before freezing the public tool catalog.
    const exposed = Object.create(null);
    for (const path of Object.keys(declared)) exposed[path] = lookup(path);
    globalThis.tools = new Proxy(Object.freeze(exposed), {
        get(object, key, receiver) {
            if (typeof key !== "string" || ignored(key) || Reflect.has(object, key))
                return Reflect.get(object, key, receiver);
            return lookup(key);
        },
    });
});
