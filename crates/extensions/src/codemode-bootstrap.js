(() => {
    const stringify = value => typeof value === "string" ? value : JSON.stringify(value) ?? String(value);
    const emit = (kind, value, mimeType = "") => {
        const error = __emit(kind, value, mimeType);
        if (error) throw new Error(error);
    };
    globalThis.text = value => emit("text", stringify(value));
    globalThis.image = value => {
        if (typeof value === "object" && value !== null && "image_url" in value) value = value.image_url;
        if (typeof value === "string") {
            const match = /^data:(image\/(?:png|jpeg|gif|webp));base64,([A-Za-z0-9+/=\s]+)$/.exec(value);
            if (!match) throw new Error("image requires a PNG, JPEG, GIF or WebP data URL");
            value = { type: "image", mimeType: match[1], data: match[2].replace(/\s/g, "") };
        }
        if (!value || value.type !== "image" || typeof value.data !== "string") throw new Error("invalid image block");
        emit("image", value.data, typeof value.mimeType === "string" ? value.mimeType : "");
    };
    globalThis.console = Object.freeze(Object.fromEntries(["log", "info", "warn", "error", "debug"].map(name => [name, (...args) => emit("console", args.map(stringify).join(" "))])));
    const values = Object.create(null);
    for (const [key, value] of Object.entries(__initial_store)) values[key] = JSON.stringify(value);
    let storedChars = Object.entries(values).reduce((size, [key, value]) => size + key.length + value.length, 0);
    let changed = false;
    const checkKey = (name, key) => {
        if (typeof key !== "string") throw new TypeError(name + "() key must be a string");
    };
    globalThis.load = key => {
        checkKey("load", key);
        return Object.hasOwn(values, key) ? JSON.parse(values[key]) : undefined;
    };
    globalThis.store = (key, value) => {
        checkKey("store", key);
        if (value === undefined) {
            const previous = Object.hasOwn(values, key) ? key.length + values[key].length : 0;
            delete values[key];
            storedChars -= previous;
            changed = true;
            return;
        }
        let encoded;
        try { encoded = JSON.stringify(value); }
        catch (_) { throw new TypeError("stored value is not JSON serializable"); }
        if (encoded === undefined) throw new TypeError("stored value is not JSON serializable");
        if (encoded.length > 262144) throw new RangeError("stored value exceeds size limit");
        // JSON.stringify can invoke toJSON, which may mutate this same key.
        const previous = Object.hasOwn(values, key) ? key.length + values[key].length : 0;
        const size = storedChars - previous + key.length + encoded.length;
        if (size > 1048576) throw new RangeError("store exceeds size limit");
        values[key] = encoded;
        storedChars = size;
        changed = true;
    };
    const tools = Object.create(null);
    const aliases = new Map();
    const registered = new Map();
    const scopedAliases = new Map();
    // Keep exact bindings for names the script has seen, even if withdrawn.
    const publishedOwners = new Map();
    let livePublishedOwners = new Map();
    let liveOriginalNames = new Map();
    let withdrawnMcpTools = new Set();
    // Only namespace names reach JavaScript. The Rust host retains the
    // original connection attempt across awaits, replacement and cancellation.
    const pendingNames = typeof __pending_namespaces === "undefined" ? [] : __pending_namespaces;
    const pending = new Set(pendingNames);
    const pendingByLength = [...pending].sort((a, b) => b.length - a.length);
    const comparable = name => name.toLowerCase().replace(/[^a-z0-9]/g, "");
    const embeddedServers = new Set();
    const invoke = async (name, args, owner = null, flat = false, exact = false) => {
        const result = JSON.parse(await __call_tool(name, JSON.stringify(args), owner, flat, exact));
        // A pending call can publish a namespace even when the call rejects.
        const withdrawn = result.withdrawnMcpTools;
        if (withdrawn !== undefined && (withdrawn.length !== withdrawnMcpTools.size ||
            withdrawn.some(name => !withdrawnMcpTools.has(name)))) {
            withdrawnMcpTools = new Set(withdrawn);
            rebuildAliasRules();
        }
        if (!result.ok) throw new Error(result.error);
        return result.value;
    };
    const pendingOwner = key => pendingByLength.find(name => key.startsWith(name + "__") && key.length > name.length + 2);
    const implicitProbe = key => key === "then" || key === "toJSON";
    // QuickJS reads a callable proxy's name in Function.prototype.toString.
    const stringifyFunctionView = () => "function () { [native code] }";
    const memberPath = (call, getMember, shadowsInherited) => {
        delete call.name;
        delete call.length;
        return new Proxy(Object.freeze(call), {
            get(object, key, receiver) {
                if (key === Symbol.toPrimitive) return stringifyFunctionView;
                if (implicitProbe(key)) return undefined;
                if (typeof key !== "string" ||
                    Object.hasOwn(object, key) || (key in object && !shadowsInherited?.(key))) {
                    return Reflect.get(object, key, receiver);
                }
                return getMember(key);
            },
        });
    };
    const flatMember = (name, member) => {
        const path = name + "__" + member;
        // Keep comparing flat owners after a partial key reaches a server
        // boundary. Exact exported and discovered tools still win.
        if (embeddedNamespaces.has(path) && !Object.hasOwn(flatTools, path) && !publishedOwners.has(path)) {
            const owner = pendingOwner(path);
            if (owner) return toolPath(path, owner, true);
        }
        return exposedTools[path];
    };
    const flatPrefix = (name, call) => memberPath((args = {}) => call(args), key => flatMember(name, key));
    const publishedOwner = (name, flat, selectedOwner) => {
        const owner = publishedOwners.get(name);
        if (selectedOwner !== undefined && owner !== selectedOwner) return undefined;
        return owner !== undefined && (flat || name.startsWith(owner + "__")) ? owner : undefined;
    };
    const atOrBelow = (name, path) => name === path || name.startsWith(path + "__");
    const hasPublishedChild = (path, selectedOwner) => {
        for (const [name, owner] of livePublishedOwners) {
            if (!withdrawnMcpTools.has(name) && (selectedOwner === undefined || owner === selectedOwner) &&
                atOrBelow(name, path)) return true;
        }
        return false;
    };
    function* embeddedMemberPaths(owner) {
        for (const owners of [registered, livePublishedOwners]) {
            for (const [name, candidateOwner] of owners) {
                if (candidateOwner === owner && !withdrawnMcpTools.has(name)) yield name;
            }
        }
        for (const [original, candidates] of scopedAliases.get(owner)?.members ?? []) {
            if (!withdrawnMcpTools.has(original) &&
                candidates.some(name => !withdrawnMcpTools.has(name))) yield original;
        }
        for (const [name, original] of liveOriginalNames) {
            if (livePublishedOwners.get(name) === owner && original.startsWith(owner + "__") &&
                !withdrawnMcpTools.has(name) && !withdrawnMcpTools.has(original)) yield original;
        }
    }
    const embeddedMembers = new Map();
    const embeddedMember = (owner, name) => {
        let members = embeddedMembers.get(owner);
        if (!members) {
            members = { tools: new Set(), parents: new Set() };
            const prefix = owner + "__";
            for (const path of embeddedMemberPaths(owner)) {
                if (!path.startsWith(prefix)) continue;
                members.tools.add(path);
                // Extra underscores can be part of either member segment.
                for (let i = path.indexOf("__", prefix.length); i !== -1; i = path.indexOf("__", i + 1)) {
                    members.parents.add(path.slice(0, i));
                }
            }
            embeddedMembers.set(owner, members);
        }
        return { tool: members.tools.has(name), hasChildren: members.parents.has(name) };
    };
    const routedTool = (name, owner, flat, boundOwner) => memberPath((args = {}) => {
        // Discovery can bind a cached path. Keep that owner once bound.
        boundOwner ??= publishedOwner(name, flat, flat ? undefined : owner);
        if (boundOwner !== undefined) return invoke(name, args, boundOwner, false, true);
        if (!flat && embeddedNamespaces.has(owner)) {
            // The same owner-relative path also serves old members once registered.
            const tool = registered.get(name) === owner ? tools[name] : scopedAlias(name, owner);
            if (tool) return tool(args);
            if (!pending.has(owner)) throw new TypeError("No callable tool named " + name);
        }
        return invoke(name, args, owner, flat);
    }, key => {
        if (flat) return flatMember(name, key);
        if (!embeddedNamespaces.has(owner) && namespaces.has(name)) return namespace(name)[key];
        return toolPath(name + "__" + key, owner);
    }, key => {
        // A saved pending path can become a namespace when a child is published.
        // An exact tool at that path keeps its normal function properties.
        const selectedOwner = flat ? undefined : owner;
        if (boundOwner !== undefined || publishedOwner(name, flat, selectedOwner) !== undefined) return false;
        // Unresolved server prefixes can expose names inherited from Object.prototype.
        if (flat && pending.has(name) && embeddedNamespaces.has(name) && key in Object.prototype) return true;
        const child = name + "__" + key;
        if (flat || !embeddedNamespaces.has(owner)) return hasPublishedChild(child, selectedOwner);
        const parent = embeddedMember(owner, name);
        if (parent.tool || !parent.hasChildren) return false;
        const member = embeddedMember(owner, child);
        return member.tool || member.hasChildren;
    });
    const publishedTool = (name, flat, selectedOwner) => {
        const owner = publishedOwner(name, flat, selectedOwner);
        return owner === undefined ? undefined : routedTool(name, owner, flat, owner);
    };
    const toolPath = (name, owner, flat = false, exactNamespaceKey = false) => {
        // Reading a member must not start discovery, make a call, or create
        // a thenable. The member may itself have more path segments.
        // An explicit embedded namespace already fixed the server boundary.
        if (embeddedServers.size && (flat || !embeddedNamespaces.has(owner))) {
            checkEmbeddedNamespace(name.split("__"), "tools." + name, owner, exactNamespaceKey);
        }
        return routedTool(name, owner, flat);
    };
    const scopedAlias = (name, owner) => {
        const candidates = scopedAliases.get(owner)?.members.get(name);
        if (candidates === undefined) return undefined;
        const matches = candidates.filter(candidate => !withdrawnMcpTools.has(candidate));
        if (withdrawnMcpTools.has(name) || matches.length === 0) {
            throw new TypeError("No callable tool named " + name);
        }
        if (matches.length > 1) {
            throw new TypeError("Ambiguous tool " + name + ". Use an exact name from ALL_TOOLS.");
        }
        return tools[matches[0]];
    };
    for (const tool of __catalog) {
        // Published attempts are listed at startup and still use their captured
        // pending routes for calls and namespace resolution.
        if (tool.arrived) {
            publishedOwners.set(tool.name, tool.namespace);
            livePublishedOwners.set(tool.name, tool.namespace);
            if (tool.preRegistrationName) liveOriginalNames.set(tool.name, tool.preRegistrationName);
            continue;
        }
        tools[tool.name] = (args = {}) => invoke(tool.name, args);
        const alias = tool.name.replace(/[^A-Za-z0-9_$]/g, "_");
        if (tool.namespace) registered.set(tool.name, tool.namespace);
        const owner = tool.namespace;
        const original = tool.preRegistrationName;
        if (owner?.startsWith("mcp__") && original?.startsWith(owner + "__")) {
            if (!scopedAliases.has(owner)) {
                scopedAliases.set(owner, { members: new Map(), parents: new Set() });
            }
            const { members, parents } = scopedAliases.get(owner);
            if (!members.has(original)) members.set(original, []);
            members.get(original).push(tool.name);
            for (let i = original.indexOf("__", owner.length + 2); i !== -1; i = original.indexOf("__", i + 2)) {
                parents.add(original.slice(0, i));
            }
        }
        if (aliases.has(alias) && aliases.get(alias) !== tool.name) aliases.set(alias, null);
        else aliases.set(alias, tool.name);
    }
    const generatedAliases = new Set();
    for (const [alias, original] of aliases) {
        if (alias in tools) continue;
        tools[alias] = original === null ? () => { throw new Error("ambiguous tool alias"); } : tools[original];
        generatedAliases.add(alias);
    }
    const comparablePath = name => name.split("__").map(comparable).join("__");
    const startupOwners = new Set([...registered.values(), ...publishedOwners.values()]);
    const mcpServers = new Set([...startupOwners, ...pending]
        .filter(owner => owner.startsWith("mcp__"))
        .map(owner => owner.slice(5)));
    const mcpServerKeys = new Set([...mcpServers].map(comparable));
    const embeddedNamespaces = new Map([...mcpServers]
        .filter(server => server.includes("__"))
        .map(server => ["mcp__" + server, []]));
    for (const { name, namespace: owner } of __catalog) {
        const keys = embeddedNamespaces.get(owner);
        if (keys && name.startsWith(owner + "__")) keys.push(name.slice(owner.length + 2));
    }
    const resolveMcpServer = (part, paths, label) => {
        if (mcpServers.has(part)) return part;
        const wanted = comparable(part);
        const matches = new Set([...mcpServers].filter(server => comparable(server) === wanted));
        // Keep path-based lookups for host tools without registration metadata.
        for (const path of paths) {
            if (comparable(path[1]) === wanted) matches.add(path[1]);
        }
        if (matches.size > 1) {
            throw new TypeError("Ambiguous namespace " + label + ". Use an exact name from ALL_TOOLS.");
        }
        return matches.values().next().value;
    };
    const checkEmbeddedNamespace = (parts, label, flatOwner, exactNamespaceKey = false) => {
        if (!embeddedServers.size || parts.length < 3) return;
        const path = parts.map(comparable).join("__");
        const selected = flatOwner === undefined ? undefined : comparablePath(flatOwner);
        const literal = parts.join("__");
        const terminal = parts.at(-1);
        // A complete top-level namespace key does not read an inherited property.
        const readablePrefix = (exactNamespaceKey || !(terminal in Object.prototype)) &&
            (pending.has(literal) || [...pending].some(name => registered.has(name) && comparablePath(name) === path));
        for (const server of embeddedServers) {
            const owner = comparablePath(server);
            if (selected === owner || selected?.startsWith(owner + "__")) continue;
            // A pending server prefix can itself be a callable member of a
            // shorter owner. Reading that prefix does not select a server.
            // Recheck its children with the original spelling and path style.
            if (path === owner && readablePrefix) continue;
            if (path === owner || path.startsWith(owner + "__")) {
                throw new TypeError("Ambiguous namespace " + label + ". Use an exact name from ALL_TOOLS.");
            }
        }
    };
    const checkMemberPath = (prefix, key, label, flatOwner) => {
        if (embeddedServers.size && prefix !== undefined) {
            checkEmbeddedNamespace((prefix + key).split("__"), label, flatOwner);
        }
    };
    // Aliases and namespaces are lookups only. Keep enumeration and 'in'
    // checks tied to the actual exported members.
    const members = (target, names, label, prefix, selectedOwner) => {
        const namespaceOwner = prefix?.slice(0, -2);
        const connectingNamespace = pending.has(namespaceOwner);
        const embeddedOwner = embeddedNamespaces.has(selectedOwner) ? selectedOwner : undefined;
        // An explicitly selected embedded owner fixes the server boundary.
        const inferNamespace = prefix !== undefined && embeddedOwner === undefined;
        // Only registered members contribute fixed alias candidates. Startup
        // arrivals are still exported, but their loose aliases use the live set.
        const candidates = names.filter(name => prefix === undefined || aliases.has(prefix + name))
            .map(name => ({ name, key: comparable(name) }));
        return new Proxy(Object.freeze(target), {
            get(object, key, receiver) {
                if (prefix && key === Symbol.toPrimitive) return stringifyFunctionView;
                if (typeof key !== "string") return Reflect.get(object, key, receiver);
                const own = Object.hasOwn(object, key);
                if (!own && implicitProbe(key)) return undefined;
                if (prefix && inferNamespace) checkMemberPath(prefix, key, label + "." + key);
                // A frozen own member must keep its exported value. Namespace
                // lookups can still prefer a newly published tool to an inherited method.
                if (own) return Reflect.get(object, key, receiver);
                if (prefix !== undefined) {
                    const name = prefix + key;
                    const published = publishedTool(name, prefix === "", selectedOwner);
                    if (published) return published;
                    if (embeddedOwner) {
                        const member = embeddedMember(embeddedOwner, name);
                        if (member.tool || member.hasChildren) return toolPath(name, embeddedOwner);
                    }
                    const original = scopedAlias(name, selectedOwner);
                    if (original) return original;
                    if (prefix === "") {
                        const owner = pendingOwner(name);
                        const exactNamespaceKey = embeddedNamespaces.has(name);
                        // A pending server key can also be a flat prefix of a shorter
                        // pending owner. Keep it unresolved until a call, unless the
                        // startup catalog declares a server at or below this boundary.
                        if (exactNamespaceKey && (!owner || !pending.has(name) ||
                            [...startupOwners].some(candidate => atOrBelow(candidate, name)))) {
                            return namespaceView(name, name, embeddedNamespaces.get(name), embeddedGroups);
                        }
                        if (owner) return toolPath(name, owner, true, exactNamespaceKey);
                    }
                }
                // A namespace with no startup members can still receive a tool with an inherited name.
                if ((!connectingNamespace || names.length > 0) && key in Object.prototype) {
                    return Reflect.get(object, key, receiver);
                }
                if (prefix === "") checkMemberPath(prefix, key, label + "." + key);
                if (inferNamespace && namespaces.has(prefix + key)) return namespace(prefix + key);
                const wanted = comparable(key);
                const liveCandidates = candidates.filter(({ name }) =>
                    !withdrawnMcpTools.has(aliases.get(prefix + name)));
                const matches = liveCandidates.filter(item => item.key === wanted);
                const published = [];
                if (prefix !== undefined) {
                    for (const [name, owner] of livePublishedOwners) {
                        if (withdrawnMcpTools.has(name) || !name.startsWith(prefix) ||
                            (selectedOwner !== undefined && owner !== selectedOwner)) continue;
                        const member = name.slice(prefix.length);
                        if (comparable(member) !== wanted) continue;
                        if (selectedOwner !== undefined) {
                            published.push(name);
                        } else if (!matches.some(item => aliases.get(prefix + item.name) === name)) {
                            matches.push({ name: member, publishedName: name });
                        }
                    }
                }
                const split = prefix === undefined ? -1 : key.indexOf("__");
                const serverPath = prefix === "mcp__" && (split !== -1 || mcpServerKeys.has(wanted));
                const mcpPath = prefix === "" && split !== -1 && mcpServers.size > 0 &&
                    comparable(key.slice(0, split)) === "mcp";
                // After an MCP server was selected, a known child namespace
                // owns the rest of a mixed path just as it does a dotted one.
                if (inferNamespace && prefix.startsWith("mcp__") && prefix !== "mcp__" && split > 0 && !key.includes("___")) {
                    const child = namespace(prefix + key.slice(0, split));
                    if (child) return child[key.slice(split + 2)];
                }
                // A flat tool such as web-search may be spelled Web__Search.
                // Resolve that spelling before traversing a coincidental web
                // namespace, but never choose between two matching tools.
                const flat = !serverPath && !mcpPath && matches.some(item => !item.name.includes("__"));
                if (flat && split !== -1 && matches.length > 1) {
                    throw new TypeError("Ambiguous tool " + label + "." + key + ". Use an exact name from ALL_TOOLS.");
                }
                // If the caller joined segments (McpDocs__ListUsers),
                // the sole whole-name match wins over an unrelated
                // mcpdocs namespace. Otherwise honor the selected parent.
                const joined = !serverPath && !mcpPath && split !== -1 && matches.length === 1 &&
                    comparable(key.slice(0, split)) !== comparable(matches[0].name.split("__", 1)[0]);
                if (inferNamespace && !flat && joined && !key.includes("___")) {
                    // A matching namespace still takes precedence over a
                    // sibling's collapsed spelling, including mixed paths.
                    const group = namespace(prefix + key);
                    if (group) return group;
                }
                // Within tools.mcp, an explicit server segment owns the remaining path.
                if (inferNamespace && !flat && !joined && split !== -1 && !key.includes("___")) {
                    const parent = namespace(prefix + key.slice(0, split));
                    if (parent) return parent[key.slice(split + 2)];
                }
                if (inferNamespace && requiresExactName(prefix, wanted)) {
                    throw new TypeError("Ambiguous namespace " + label + "." + key + ". Use an exact name from ALL_TOOLS.");
                }
                if (selectedOwner !== undefined && !key.includes("___") && published.length) {
                    if (inferNamespace) {
                        for (const name of published) checkMemberPath("", name, label + "." + key);
                    }
                    // Resolve the member against the captured owner's current
                    // catalog, including its names from before registration.
                    return routedTool(prefix + key, selectedOwner, false);
                }
                if (!serverPath && !mcpPath && (flat || !key.includes("___")) && matches.length) {
                    if (matches.length > 1 && matches.some(item => item.publishedName !== undefined)) {
                        throw new TypeError("Ambiguous tool " + label + "." + key + ". Use an exact name from ALL_TOOLS.");
                    }
                    const { name, publishedName } = matches[0];
                    if (matches.length === 1 && (prefix === undefined || aliases.get(prefix + name) !== null)) {
                        const owner = publishedName === undefined
                            ? registeredOwner(prefix + name)
                            : livePublishedOwners.get(publishedName);
                        // A collapsed alias of a registered MCP tool selects
                        // the whole name without traversing a server path.
                        const wholeMcpName = split === -1 && (prefix === "" || prefix === "mcp__") &&
                            owner?.startsWith("mcp__") && (prefix + name).startsWith(owner + "__");
                        if (!wholeMcpName && inferNamespace) checkMemberPath(prefix, name, label + "." + key);
                        if (publishedName !== undefined) {
                            if (!aliasablePublished.has(publishedName)) {
                                throw new TypeError("Ambiguous tool path " + label + "." + key + ". Use an exact name from ALL_TOOLS.");
                            }
                            return publishedTool(publishedName, prefix === "");
                        }
                        // Loose aliases do not inherit a published tool's exact route.
                        return prefix === undefined || embeddedOwner ? object[name] : tools[prefix + name];
                    }
                }
                if (inferNamespace) {
                    if (key.includes("___")) {
                        throw new TypeError("Ambiguous tool path " + label + "." + key + ". Use an exact name from ALL_TOOLS.");
                    }
                    const group = namespace(prefix + key);
                    if (group) return group;
                }
                if (connectingNamespace) return toolPath(prefix + key, namespaceOwner);
                if (key in object) return Reflect.get(object, key, receiver);
                const suggestions = matches.length ? matches : liveCandidates.filter(item =>
                    wanted && (item.key.includes(wanted) || wanted.includes(item.key)));
                let message = label + "." + key + " does not exist.";
                if (suggestions.length) {
                    message += " Did you mean " + suggestions.slice(0, 5).map(item => label + "." + item.name).join(", ") + "?";
                } else if (names.length <= 20) {
                    message += " Available: " + names.join(", ") + ".";
                }
                if (prefix !== undefined) {
                    const path = selectedOwner ? selectedOwner + "." + prefix.slice(selectedOwner.length + 2) + key :
                        serverPath && split !== -1 ? "mcp." + key : prefix + key;
                    message += " await api(" + JSON.stringify(path) + ") shows the APIs it may mean.";
                }
                throw new TypeError(message + " Check for a member with " + JSON.stringify(key) + " in " + label + ".");
            },
        });
    };
    // A run of three underscores can end the server name or start the
    // tool name. Keep that flat key callable, but avoid guessing a split.
    // Reserve aliases relative to each real parent. Flattening the entire
    // path could shadow an unrelated server such as docs__v2 vs docsv2.
    const exactOnly = new Set();
    const embeddedAliases = new Set();
    const requiresExactName = (prefix, key) => exactOnly.has(prefix + key) ||
        (embeddedAliases.size > 0 && embeddedAliases.has(comparablePath(prefix) + key));
    const identifiers = [];
    const paths = [];
    const namespaces = new Set();
    const aliasablePublished = new Set();
    const registeredOwner = name => registered.get(name) ?? registered.get(aliases.get(name));
    const indexToolPath = (name, owner) => {
        // A server name is one registered identifier. Do not turn a
        // separator inside it into a child of an unrelated server.
        if (owner?.startsWith("mcp__")) {
            const server = owner.slice(5);
            if (server.includes("__") || server.startsWith("_") || server.endsWith("_")) {
                if (server.includes("__")) {
                    embeddedServers.add(owner);
                    // A server may also be spelled by a different server's
                    // child path. Reserve the alias at each boundary.
                    if (name.startsWith(owner + "__")) {
                        for (let i = owner.indexOf("__", 5); i !== -1; i = owner.indexOf("__", i + 2)) {
                            const parent = comparablePath(owner.slice(0, i + 2));
                            embeddedAliases.add(parent + comparable(name.slice(i + 2)));
                        }
                    }
                }
                exactOnly.add(comparable(name));
                exactOnly.add("mcp__" + comparable(name.slice(5)));
                exactOnly.add("mcp__" + comparable(server));
                return false;
            }
            // A shortened name may truncate the server itself. Only names
            // under the literal owner can contribute members to its view.
            if (!name.startsWith(owner + "__")) return false;
        }
        const boundary = name.indexOf("___");
        if (boundary === -1) return true;
        const parts = name.split(/_{2,}/);
        let parent = "";
        for (const [i, part] of parts.entries()) {
            exactOnly.add(parent + comparable(parts.slice(i).join("")));
            // Either side of the delimiter may carry extra underscores.
            // The registered MCP prefix itself is always literal.
            if (parent.length + part.length >= boundary && !(i === 0 && name.startsWith("mcp__"))) {
                exactOnly.add(parent + comparable(part));
            }
            // Stop at the first ambiguous boundary. An _lab sibling
            // cannot reserve members under an exactly selected lab.
            if (parent.length > boundary) break;
            parent += part + "__";
        }
        return false;
    };
    const rebuildAliasRules = (startup = false) => {
        embeddedMembers.clear();
        exactOnly.clear();
        embeddedAliases.clear();
        embeddedServers.clear();
        aliasablePublished.clear();
        for (const name of new Set([...aliases.keys(), ...livePublishedOwners.keys()])) {
            const owner = withdrawnMcpTools.has(name) ? undefined : livePublishedOwners.get(name);
            const livePath = owner !== undefined && indexToolPath(name, owner);
            const registeredPath = aliases.has(name) && !withdrawnMcpTools.has(aliases.get(name)) &&
                indexToolPath(name, registeredOwner(name));
            if (livePath) aliasablePublished.add(name);
            if (!startup || !(livePath || registeredPath)) continue;
            if (aliases.has(name)) identifiers.push(name);
            paths.push(name.split("__"));
            for (let i = name.indexOf("__"); i !== -1; i = name.indexOf("__", i + 2)) {
                namespaces.add(name.slice(0, i));
            }
        }
        for (const name of pending) {
            if (!name.startsWith("mcp__")) continue;
            const server = name.slice(5);
            if (server.includes("__")) embeddedServers.add(name);
            if (server.includes("__") || server.startsWith("_") || server.endsWith("_")) {
                exactOnly.add("mcp__" + comparable(server));
            }
        }
    };
    rebuildAliasRules(true);
    const addNamespacePath = segments => {
        for (let i = 1; i <= segments.length; i++) namespaces.add(segments.slice(0, i).join("__"));
        paths.push([...segments, null]);
    };
    for (const name of new Set([...pending, ...scopedAliases.keys()])) {
        const server = name.startsWith("mcp__") ? name.slice(5) : name;
        if (server.includes("__") || server.startsWith("_") || server.endsWith("_")) continue;
        addNamespacePath(name.split("__"));
    }
    // An old nested member can outlive the path in its shortened published name.
    // Index only its parent path so no alias becomes an exported member.
    for (const [owner, { parents }] of scopedAliases) {
        if (!namespaces.has(owner)) continue;
        for (const parent of parents) addNamespacePath(parent.split("__"));
    }
    const groups = new Map();
    const embeddedGroups = new Map();
    const namespace = requested => {
        if (groups.has(requested)) return groups.get(requested);
        // Resolve one segment at a time. Never mix the tools of servers
        // whose names differ only in punctuation or letter case.
        let candidates = paths;
        const parts = requested.split("__");
        for (const [i, part] of parts.entries()) {
            const nested = candidates.filter(path => path.length > i + 1);
            if (!nested.length) return undefined;
            candidates = nested.filter(path => path[i] === part);
            if (candidates.length) continue;
            const parent = i ? nested[0].slice(0, i).join("__") + "__" : "";
            const wanted = comparable(part);
            if (requiresExactName(parent, wanted)) {
                throw new TypeError("Ambiguous namespace tools." + requested + ". Use an exact name from ALL_TOOLS.");
            }
            if (i === 1 && nested[0][0] === "mcp") {
                const server = resolveMcpServer(part, nested, "tools." + requested);
                candidates = nested.filter(path => path[i] === server);
            } else {
                candidates = nested.filter(path => comparable(path[i]) === wanted);
            }
            if (!candidates.length) return undefined;
            if (candidates.some(path => path[i] !== candidates[0][i])) {
                throw new TypeError("Ambiguous namespace tools." + requested + ". Use an exact name from ALL_TOOLS.");
            }
        }
        // A nested tool prefix like docs.v2 can spell the registered
        // server docs__v2. A namespace view cannot disambiguate that
        // path, so require an exact flat tool name before dispatch.
        const resolved = candidates[0].slice(0, parts.length);
        checkEmbeddedNamespace(resolved, "tools." + requested);
        const prefix = resolved.join("__");
        // The same flattened name can spell search._lookup or search_.lookup.
        const selectedOwner = resolved[0] === "mcp" && resolved.length > 1
            ? resolved.slice(0, 2).join("__")
            : undefined;
        const keys = candidates.filter(path => path.at(-1) !== null)
            .map(path => path.slice(parts.length).join("__"));
        return namespaceView(prefix, selectedOwner, keys);
    };
    const namespaceView = (prefix, selectedOwner, declaredKeys, cache = groups) => {
        if (cache.has(prefix)) return cache.get(prefix);
        // The exact flat tool keys still expose tools named then and toJSON.
        const keys = declaredKeys.filter(key => !implicitProbe(key));
        const label = "tools." + prefix;
        const group = () => {
            if (!keys.length) {
                throw new TypeError(label + " is a namespace. Call a tool by name or await api(" + JSON.stringify(prefix) + ").");
            }
            throw new TypeError(label + " is a namespace, not a tool: call one of its tools, " +
                label + "." + keys[0] + "(args). await api(" + JSON.stringify(prefix) + ") shows them.");
        };
        // Function metadata must not shadow nested namespaces.
        delete group.name;
        delete group.length;
        const embedded = embeddedNamespaces.has(selectedOwner);
        for (const key of keys) {
            const name = prefix + "__" + key;
            // Even without a known child, keep subsequent reads in this owner.
            // The flat tool can carry a proxy that continues in the global catalog.
            if (embedded) {
                const value = publishedTool(name, false, selectedOwner) ?? toolPath(name, selectedOwner);
                Object.defineProperty(group, key, { value, enumerable: true });
                continue;
            }
            // A script may keep the namespace while discovery publishes an exact
            // tool over a generated alias. Look up its owner at member access.
            const member = (pending.size || scopedAliases.has(selectedOwner)) && generatedAliases.has(name)
                ? { get: () => publishedTool(name, false, selectedOwner) ?? scopedAlias(name, selectedOwner) ?? tools[name] }
                : { value: publishedTool(name, false, selectedOwner) ?? tools[name] };
            Object.defineProperty(group, key, { ...member, enumerable: true });
        }
        const view = members(group, keys, label, prefix + "__", selectedOwner);
        cache.set(prefix, view);
        return view;
    };
    // A ready tool may also be a prefix of a pending tool. Calling it still
    // goes to the ready tool; reading another member continues the flat lookup.
    let flatTools = tools;
    if (pending.size) {
        for (const key of Object.keys(tools)) {
            if (pendingOwner(key)) tools[key] = flatPrefix(key, tools[key]);
        }
        // When the key itself names a pending server, only exact flat
        // access may continue into that server's members.
        for (const key of pending) {
            if (!Object.hasOwn(tools, key) || pendingOwner(key)) continue;
            if (flatTools === tools) flatTools = Object.assign(Object.create(null), tools);
            flatTools[key] = flatPrefix(key, tools[key]);
        }
        // Startup arrivals are own properties of the flat view.
        if ((publishedOwners.size || generatedAliases.size) && flatTools === tools) {
            flatTools = Object.assign(Object.create(null), tools);
        }
        for (const key of publishedOwners.keys()) flatTools[key] = publishedTool(key, true);
        // Discovery can supersede a generated alias without adding keys.
        for (const key of generatedAliases) {
            if (publishedOwners.has(key)) continue;
            const fallback = flatTools[key];
            Object.defineProperty(flatTools, key, { get: () => publishedTool(key, true) ?? fallback });
        }
    }
    const exposedTools = members(flatTools, identifiers, "tools", "");
    globalThis.tools = exposedTools;
    globalThis.ALL_TOOLS = Object.freeze(__catalog.map(({ name, description }) => Object.freeze({ name, description })));
    const discover = async (operation, args) => {
        const reply = JSON.parse(await __discover(operation, JSON.stringify(args)));
        if (!reply.ok) throw new Error(reply.error);
        // Rust reports the names still visible after this discovery.
        livePublishedOwners = new Map(Object.entries(reply.publishedOwners));
        liveOriginalNames = new Map(Object.entries(reply.publishedOriginalNames ?? {}));
        withdrawnMcpTools = new Set(reply.withdrawnRegistered);
        for (const [name, owner] of livePublishedOwners) publishedOwners.set(name, owner);
        rebuildAliasRules();
        return reply.value;
    };
    globalThis.searchTools = async (...args) => {
        // Normalize public arguments through the same JSON boundary as Pi.
        const [query, options] = JSON.parse(JSON.stringify(args));
        if (typeof query !== "string") throw new Error("searchTools() expects a query string");
        const limit = options?.limit ?? 8;
        if (!Number.isInteger(limit) || limit <= 0) throw new Error("searchTools() limit must be a positive integer");
        const namespace = options?.namespace;
        if (namespace != null && typeof namespace !== "string")
            throw new Error("searchTools() namespace must be a string");
        return discover("search", [query, limit, namespace || null]);
    };
    globalThis.api = async (...args) => discover("api", args.flat());
    globalThis.describeTool = async (...args) => {
        const [name] = JSON.parse(JSON.stringify(args));
        if (typeof name !== "string") throw new Error("describeTool() expects a tool name");
        return (await discover("tool", [name])) ?? undefined;
    };
    globalThis.describeNamespace = async (...args) => {
        const [name] = JSON.parse(JSON.stringify(args));
        if (typeof name !== "string") throw new Error("describeNamespace() expects a namespace name");
        return (await discover("namespace", [name])) ?? undefined;
    };
    const callModel = __call_model_operation;
    const modelType = type => {
        if (!["chat", "classifier", "image"].includes(type))
            throw new Error(`Unknown model type ${JSON.stringify(type)}. Use "chat", "image", or "classifier".`);
        return type;
    };
    const modelProvider = provider => {
        if (provider == null) return undefined;
        if (typeof provider !== "string") throw new Error("provider must be a string");
        return provider;
    };
    const describeModelArg = value => {
        if (value == null) return String(value);
        if (Array.isArray(value)) return value.length ? "an array" : "an empty array";
        if (typeof value === "object") {
            const keys = Object.keys(value);
            return keys.length ? `{ ${keys.slice(0, 6).join(", ")}${keys.length > 6 ? ", ..." : ""} }` : "{}";
        }
        return typeof value === "string" ? "a string" : `a ${typeof value}`;
    };
    const listModels = async (available, lookup, ...args) => {
        // Pi passes spread arguments through a JSON boundary before checking them.
        const [kind, owner, modelId] = JSON.parse(JSON.stringify(args));
        const reply = JSON.parse(await callModel(JSON.stringify({ action: "list", type: modelType(kind), provider: modelProvider(owner), available, id: lookup ? modelId : undefined })));
        if (!reply.ok) throw new Error(reply.error);
        return reply.value;
    };
    const record = value => typeof value === "object" && value !== null && !Array.isArray(value);
    const imageBlock = value => record(value) && value.type === "image" && typeof value.data === "string" && typeof value.mimeType === "string";
    const validateContext = (action, context) => {
        const name = action === "classify" ? "models.classify()" : "models.generateImages()";
        if (!record(context)) throw new Error(`${name} expects a context object`);
        if (action === "classify") {
            if (!record(context.state)) throw new Error(`${name} context.state must be an object`);
            if (context.images !== undefined && (!Array.isArray(context.images) || !context.images.every(imageBlock)))
                throw new Error(`${name} context.images must be an array of image blocks`);
            if (!record(context.questions) || !Object.keys(context.questions).length)
                throw new Error(`${name} context.questions must map question IDs to questions`);
            for (const [id, question] of Object.entries(context.questions)) {
                if (!record(question) || typeof question.instructions !== "string")
                    throw new Error(`${name} context.questions.${id} must have string instructions`);
                const criteria = question.criteria;
                const strings = values => values.length > 0 && values.every(value => typeof value === "string");
                const valid = question.type === "choice" ? record(criteria) && strings(Object.values(criteria))
                    : question.type === "score" ? Array.isArray(criteria) && strings(criteria)
                    : question.type === "bool" ? record(criteria) && typeof criteria.true === "string" && typeof criteria.false === "string"
                    : false;
                if (!valid) throw new Error(`${name} context.questions.${id} has invalid type or criteria`);
            }
        } else if (!Array.isArray(context.input) || !context.input.length || !context.input.every(value =>
            record(value) && ((value.type === "text" && typeof value.text === "string") || imageBlock(value)))) {
            throw new Error(`${name} context.input must be a non-empty array of text or image blocks`);
        }
    };
    const checkImagesOptions = options => {
        if (options == null) return undefined;
        const fail = problem => {
            throw new Error(`models.generateImages() ${problem}. Expected options: { aspectRatio?, size?, sessionId?, metadata? }.`);
        };
        if (!record(options))
            fail(`expects an options object as its third argument, got ${describeModelArg(options)}`);
        const keys = Object.keys(options);
        const unknown = keys.find(key => !["aspectRatio", "size", "sessionId", "metadata"].includes(key));
        if (unknown !== undefined) fail(`does not accept options.${unknown}`);
        if (!keys.length) return undefined;
        const checked = {};
        for (const key of ["aspectRatio", "size"]) {
            if (!Object.hasOwn(options, key)) continue;
            const value = options[key];
            if (typeof value !== "string" || !value.trim())
                fail(`options.${key} must be a non-empty string, got ${describeModelArg(value)}`);
            checked[key] = value.trim();
        }
        if (Object.hasOwn(options, "sessionId")) {
            if (typeof options.sessionId !== "string")
                fail(`options.sessionId must be a string, got ${describeModelArg(options.sessionId)}`);
            checked.sessionId = options.sessionId;
        }
        if (Object.hasOwn(options, "metadata")) {
            if (!record(options.metadata))
                fail(`options.metadata must be an object, got ${describeModelArg(options.metadata)}`);
            checked.metadata = options.metadata;
        }
        return checked;
    };
    const checkClassifierOptions = options => {
        if (options == null) return undefined;
        if (!record(options))
            throw new Error("models.classify() expects an options object as its third argument");
        const unknown = Object.keys(options).find(key => key !== "sessionId");
        if (unknown !== undefined)
            throw new Error(`models.classify() does not accept options.${unknown}`);
        if (!Object.hasOwn(options, "sessionId")) return undefined;
        if (typeof options.sessionId !== "string")
            throw new Error("models.classify() options.sessionId must be a string");
        return { sessionId: options.sessionId };
    };
    const modelOperation = async (action, model, context, options) => {
        if (!record(model) || typeof model.provider !== "string" || typeof model.id !== "string")
            throw new Error(`models.${action}() expects a model with provider and id strings`);
        const { provider, id } = model;
        const resolved = JSON.parse(await callModel(JSON.stringify({ action: "resolve", type: action === "classify" ? "classifier" : "image", provider, id })));
        if (!resolved.ok) throw new Error(resolved.error);
        // Match the sandbox JSON boundary: holes, undefined and toJSON values
        // must be validated exactly as the host will receive them.
        let argumentsJson = JSON.stringify({ action, provider, id, context, options });
        const args = JSON.parse(argumentsJson);
        validateContext(action, args.context);
        if (Object.hasOwn(args, "options")) {
            args.options = action === "classify" ? checkClassifierOptions(args.options) : checkImagesOptions(args.options);
            argumentsJson = JSON.stringify(args);
        }
        const reply = JSON.parse(await callModel(argumentsJson));
        if (!reply.ok) throw new Error(reply.error);
        return reply.value;
    };
    const models = {
        getModelsOfType: (...args) => listModels(false, false, ...args),
        getAvailableOfType: (...args) => listModels(true, false, ...args),
        getModelOfType: async (...args) => {
            const values = JSON.parse(JSON.stringify(args));
            const [kind, owner, modelId] = values;
            if (typeof owner !== "string" || typeof modelId !== "string")
                throw new Error(`models.getModelOfType(type, provider, id) expects three strings, got (${values.map(describeModelArg).join(", ")}). The provider and the id are separate arguments, for example models.getModelOfType("classifier", "typesafe", "jev-latest").`);
            return (await listModels(false, true, kind, owner, modelId))[0];
        },
        classify: (model, context, options) => modelOperation("classify", model, context, options),
        generateImages: (model, context, options) => modelOperation("generateImages", model, context, options),
    };
    globalThis.models = members(models, Object.keys(models), "models");
    const exitToken = Symbol("exit");
    globalThis.exit = () => { throw exitToken; };
    globalThis.__run = async action => {
        let ok = true;
        let error;
        try {
            const result = await action();
            if (result !== undefined) text(result);
        } catch (caught) {
            if (caught !== exitToken) {
                ok = false;
                error = String(caught) + (caught?.stack ? "\n" + caught.stack : "");
            }
        }
        return JSON.stringify({ ok, error, changed, store: Object.fromEntries(Object.entries(values).map(([key, value]) => [key, JSON.parse(value)])) });
    };
})();
