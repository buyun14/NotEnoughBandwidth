package cn.ussshenzhou.notenoughbandwidth.zstd;

import cn.ussshenzhou.notenoughbandwidth.NotEnoughBandwidthConfig;
import com.github.luben.zstd.EndDirective;
import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdCompressCtx;
import com.github.luben.zstd.ZstdDecompressCtx;
import io.netty.handler.codec.DecoderException;

import java.io.Closeable;
import java.nio.ByteBuffer;

/**
 * @author USS_Shenzhou
 */
public class Context implements Closeable {
    private final ZstdCompressCtx compressCtx;
    private final ZstdDecompressCtx decompressCtx;
    private final boolean useContext;
    private final int maxPacketSize;

    public Context(boolean useContext) {
        this(useContext, NotEnoughBandwidthConfig.get().getContextLevel(), NotEnoughBandwidthConfig.get().getMaxPacketSize());
    }

    Context(boolean useContext, int windowLog, int maxPacketSize) {
        this.maxPacketSize = maxPacketSize;
        compressCtx = new ZstdCompressCtx();
        compressCtx.setLevel(3);
        compressCtx.setContentSize(false);
        compressCtx.setMagicless(true);
        compressCtx.setWindowLog(windowLog);
        decompressCtx = new ZstdDecompressCtx();
        decompressCtx.setMagicless(true);
        this.useContext = useContext;
    }

    public ByteBuffer compress(ByteBuffer raw) {
        if (useContext) {
            int maxDstSize = (int) Zstd.compressBound(raw.remaining());
            var dst = ByteBuffer.allocateDirect(maxDstSize);
            compressCtx.compressDirectByteBufferStream(dst, raw, EndDirective.FLUSH);
            dst.flip();
            return dst;
        }
        return compressCtx.compress(raw);
    }

    public ByteBuffer decompress(ByteBuffer compressed, int originalSize) {
        if (originalSize <= 0 || originalSize > maxPacketSize) {
            throw new DecoderException("Invalid NEB decompressed length: " + originalSize);
        }
        // Reserve one extra byte to detect output longer than advertised.
        var dst = ByteBuffer.allocateDirect(originalSize + 1);
        decompressCtx.decompressDirectByteBufferStream(dst, compressed);
        if (dst.position() != originalSize || compressed.hasRemaining()) {
            throw new DecoderException("NEB decompressed length mismatch");
        }
        dst.flip();
        return dst;
    }


    @Override
    public void close() {
        compressCtx.close();
        decompressCtx.close();
    }

}
