package cn.ussshenzhou.notenoughbandwidth.aggregation;

import cn.ussshenzhou.notenoughbandwidth.zstd.TestContext;
import com.github.luben.zstd.Zstd;
import io.netty.buffer.Unpooled;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.*;

public class BatchWriterTest {
    private static final int LIMIT = 4 * 1024 * 1024;

    @Test
    public void reproducesLargeFlushesInOrder() {
        for (boolean stream : new boolean[]{true, false}) {
            for (int size : new int[]{4932250, 5733226}) {
                var expected = new byte[size];
                new Random(size).nextBytes(expected);
                var result = ByteBuffer.allocate(size);
                var raw = Unpooled.directBuffer();
                var input = Unpooled.wrappedBuffer(expected);
                var sizes = new ArrayList<Integer>();
                try (var tx = TestContext.create(stream, LIMIT); var rx = TestContext.create(stream, LIMIT)) {
                    var writer = new BatchWriter(raw, LIMIT, batch -> {
                        sizes.add(batch.readableBytes());
                        assertTrue(batch.readableBytes() <= LIMIT);
                        var compressed = tx.compress(batch.nioBuffer());
                        assertTrue(compressed.remaining() + 64 <= LIMIT);
                        result.put(rx.decompress(compressed, batch.readableBytes()));
                    });
                    while (input.isReadable()) {
                        var header = input.readSlice(6);
                        var body = input.readSlice(Math.min(input.readableBytes(), 65530));
                        assertTrue(writer.append(header, body));
                    }
                    writer.flush();
                    assertEquals(2, sizes.size());
                    assertEquals(size, result.position());
                    assertArrayEquals(expected, result.array());
                } finally {
                    assertTrue(raw.release());
                    assertTrue(input.release());
                }
            }
        }
    }

    @Test
    public void accountsForPrefixAndFlushesBeforeStandalonePacket() {
        var sizes = new ArrayList<Integer>();
        var raw = Unpooled.buffer();
        var data = Unpooled.buffer(LIMIT).writeZero(LIMIT);
        try {
            var writer = new BatchWriter(raw, LIMIT, batch -> sizes.add(batch.readableBytes()));
            var header = data.slice(0, 6);
            int budget = Math.toIntExact(2L * LIMIT - Zstd.compressBound(LIMIT) - 64);
            assertTrue(writer.append(header, data.slice(0, budget - 6)));
            assertTrue(sizes.isEmpty());
            assertTrue(writer.append(header, data.slice(0, 1)));
            assertEquals(List.of(budget), sizes);
            assertFalse(writer.append(header, data.slice(0, budget - 5)));
            assertEquals(List.of(budget, 7), sizes);
            assertTrue(writer.append(header, data.slice(0, 2)));
            writer.flush();
            writer.flush();
            assertEquals(List.of(budget, 7, 8), sizes);
        } finally {
            raw.release();
            data.release();
        }
    }

    @Test
    public void respectsDecoderCountLimitEvenForEmptyBodies() {
        var sizes = new ArrayList<Integer>();
        var raw = Unpooled.buffer();
        var header = Unpooled.buffer().writeZero(3);
        try {
            var writer = new BatchWriter(raw, LIMIT, batch -> sizes.add(batch.readableBytes()));
            for (int i = 0; i < 16385; i++) {
                assertTrue(writer.append(header, Unpooled.EMPTY_BUFFER));
            }
            writer.flush();
            assertEquals(List.of(16384 * 3, 3), sizes);
        } finally {
            raw.release();
            header.release();
        }
    }
}
