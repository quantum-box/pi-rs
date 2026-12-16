((startedAt, seed) => {
    let now = startedAt;
    const OriginalDate = Date;
    const replayDate = new Proxy(OriginalDate, {
        apply() {
            return new OriginalDate(now).toString();
        },
        construct(target, args, constructor) {
            return Reflect.construct(target, args.length === 0 ? [now] : args, constructor);
        },
    });
    Object.defineProperty(OriginalDate, "now", { value: () => now });
    Object.defineProperty(OriginalDate.prototype, "constructor", { value: replayDate });
    globalThis.Date = replayDate;

    let state = seed >>> 0;
    Math.random = () => {
        state = (state + 0x6d2b79f5) >>> 0;
        let value = Math.imul(state ^ (state >>> 15), 1 | state);
        value = (value + Math.imul(value ^ (value >>> 7), 61 | value)) ^ value;
        return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
    };
    delete globalThis.__piReplayStartedAt;
    delete globalThis.__piReplaySeed;
    return time => { now = time; };
})(__piReplayStartedAt, __piReplaySeed);
