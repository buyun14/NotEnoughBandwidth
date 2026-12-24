package cn.ussshenzhou.notenoughbandwidth.aggregation;

import com.github.luben.zstd.Zstd;
import io.netty.buffer.ByteBuf;

import java.util.function.Consumer;

/** The sink consumes each batch synchronously, before its storage is reused. */
final class BatchWriter {
    static final int MAX_PACKETS = 16384;
    // Packet ID, payload identifier, compression flag and original length VarInt.
    private static final int HEADER_RESERVE = 64;
    private final ByteBuf raw;
    private final int limit;
    private final Consumer<ByteBuf> sink;
    private int count;

    BatchWriter(ByteBuf raw, int frameLimit, Consumer<ByteBuf> sink) {
        this.raw = raw;
        this.sink = sink;
        // Leave room even when compression expands incompressible data.
        long expansion = Zstd.compressBound(frameLimit) - frameLimit;
        this.limit = Math.toIntExact(frameLimit - expansion - HEADER_RESERVE);
    }

    /** Both buffers are borrowed. False asks the caller to send a standalone packet. */
    boolean append(ByteBuf header, ByteBuf body) {
        long size = (long) header.readableBytes() + body.readableBytes();
        if (count == MAX_PACKETS || size > limit - raw.readableBytes()) {
            flush();
        }
        if (size > limit) {
            return false;
        }
        raw.writeBytes(header, header.readerIndex(), header.readableBytes());
        raw.writeBytes(body, body.readerIndex(), body.readableBytes());
        count++;
        return true;
    }

    void flush() {
        if (count != 0) {
            sink.accept(raw);
            raw.clear();
            count = 0;
        }
    }
}
