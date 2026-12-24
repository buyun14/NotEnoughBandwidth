package cn.ussshenzhou.notenoughbandwidth.zstd;

/** Build contexts without bootstrapping the game configuration. */
public final class TestContext {
    public static Context create(boolean stream, int limit) {
        return new Context(stream, 23, limit);
    }
}
