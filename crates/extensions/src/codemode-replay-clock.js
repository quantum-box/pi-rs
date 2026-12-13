((startedAt, seed) => {
    const OriginalDate = Date;
    const replayDate = new Proxy(OriginalDate, {
        apply() {
            return new OriginalDate(startedAt).toString();
        },
        construct(target, args, constructor) {
            return Reflect.construct(target, args.length === 0 ? [startedAt] : args, constructor);
        },
    });
    Object.defineProperty(OriginalDate, "now", { value: () => startedAt });
    Object.defineProperty(OriginalDate.prototype, "constructor", { value: replayDate });
    globalThis.Date = replayDate;

    let state = seed >>> 0;
    Math.random = () => {
        state = (state + 0x6d2b79f5) >>> 0;
        let value = Math.imul(state ^ (state >>> 15), 1 | state);
        value = (value + Math.imul(value ^ (value >>> 7), 61 | value)) ^ value;
        return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
    };
})(__piReplayStartedAt, __piReplaySeed);
delete globalThis.__piReplayStartedAt;
delete globalThis.__piReplaySeed;
