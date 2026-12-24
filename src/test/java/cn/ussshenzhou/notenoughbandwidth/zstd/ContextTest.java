package cn.ussshenzhou.notenoughbandwidth.zstd;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.DecoderException;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Random;

import static org.junit.Assert.*;

public class ContextTest {
    @Test
    public void roundTripAtLimit() {
        byte[] bytes = new byte[4096];
        new Random(42).nextBytes(bytes);
        for (boolean streaming : new boolean[]{true, false}) {
            try (var context = new Context(streaming, 23, bytes.length)) {
                for (boolean direct : new boolean[]{true, false}) {
                    var raw = ByteBuffer.allocateDirect(bytes.length).put(bytes).flip();
                    var input = direct ? Unpooled.directBuffer() : Unpooled.buffer();
                    try {
                        input.writeBytes(context.compress(raw));
                        var decoded = ZstdHelper.decompress(context, input, bytes.length);
                        try {
                            assertEquals(ByteBuffer.wrap(bytes), decoded.nioBuffer());
                        } finally {
                            assertTrue(decoded.release());
                        }
                    } finally {
                        assertTrue(input.release());
                    }
                }
            }
        }
    }

    @Test
    public void rejectsUnderstatedLength() {
        try (var context = new Context(true, 23, 4096)) {
            var compressed = context.compress(ByteBuffer.allocateDirect(128));
            assertThrows(DecoderException.class, () -> context.decompress(compressed, 127));
        }
    }

    @Test
    public void invalidLengthsLeaveInputOwnedByCaller() {
        try (var context = new Context(true, 23, 4096)) {
            var input = Unpooled.buffer();
            try {
                input.writeBytes(context.compress(ByteBuffer.allocateDirect(128)));
                for (int size : new int[]{-1, 0, 4097, Integer.MAX_VALUE, 129}) {
                    assertThrows(DecoderException.class, () -> ZstdHelper.decompress(context, input, size));
                    assertEquals(1, input.refCnt());
                }
            } finally {
                assertTrue(input.release());
            }
        }
    }
}
