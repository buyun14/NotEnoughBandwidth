package cn.ussshenzhou.notenoughbandwidth.aggregation;

import cn.ussshenzhou.notenoughbandwidth.NotEnoughBandwidthConfig;
import cn.ussshenzhou.notenoughbandwidth.ModConstants;
import cn.ussshenzhou.notenoughbandwidth.config.ConfigHelper;
import cn.ussshenzhou.notenoughbandwidth.indextype.CustomPacketPrefixHelper;
import cn.ussshenzhou.notenoughbandwidth.stat.SimpleStatManager;
import cn.ussshenzhou.notenoughbandwidth.util.PacketBufferFactory;
import cn.ussshenzhou.notenoughbandwidth.zstd.ZstdHelper;
import com.mojang.logging.LogUtils;
import io.netty.buffer.ByteBufAllocator;
import net.minecraft.network.Connection;
import io.netty.handler.codec.DecoderException;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.protocol.common.custom.CustomPacketPayload;
import net.minecraft.resources.Identifier;
import net.neoforged.neoforge.network.filters.GenericPacketSplitter;
import net.neoforged.neoforge.network.handling.IPayloadContext;

import java.util.ArrayList;

/**
 * @author USS_Shenzhou
 */
public class PacketAggregationPacket implements CustomPacketPayload {
    public static final Type<PacketAggregationPacket> TYPE = new Type<>(Identifier.fromNamespaceAndPath(ModConstants.MOD_ID, "packet_aggregation_packet"));

    @Override
    public Type<PacketAggregationPacket> type() {
        return TYPE;
    }

    private int bakedSize;
    //----------------------------------------encode----------------------------------------
    private static final StackWalker WALKER = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE);
    private final ArrayList<AggregatedEncodePacket> packetsToEncode;
    private final ProtocolInfo<?> protocolInfo;
    private Connection connection;

    public PacketAggregationPacket(ArrayList<AggregatedEncodePacket> packetsToEncode, ProtocolInfo<?> protocolInfo, Connection connection) {
        this.packetsToEncode = packetsToEncode;
        this.protocolInfo = protocolInfo;
        this.connection = connection;
    }

    /**
     * <pre>
     * ┌---┬-----┬-----┬----┬----┬----┬----┬----...
     * │ B │ (S) │  p0 │ s0 │ d0 │ p1 │ s1 │ d1 ...
     * └---┴-----┴-----┴----┴----┴----┴----┴----...
     *           └--packet 1---┘└--packet 2---┘
     *           └----------compressed----------┘
     *
     * B = bool, whether compressed
     * S = varint, size of compressed buf. not exist if uncompressed.
     * p = prefix (medium/int/utf-8)， type of this subpacket
     * s = varint, size of this subpacket
     * d = bytes, data of this subpacket
     * </pre>
     */
    @SuppressWarnings("UnstableApiUsage")
    public void encode(RegistryFriendlyByteBuf buffer) {
        //skip GenericPacketSplitter
        if (WALKER.walk(s -> s.anyMatch(frame -> frame.getDeclaringClass() == GenericPacketSplitter.class))) {
            return;
        }
        var rawBuf = new RegistryFriendlyByteBuf(ByteBufAllocator.DEFAULT.buffer(), buffer.registryAccess(), buffer.getConnectionType());
        try {
            packetsToEncode.forEach(p -> encodePackets(rawBuf, p));
            int rawSize = rawBuf.readableBytes();
            boolean compress = rawSize >= 32;
            buffer.writeBoolean(compress);
            if (compress) {
                buffer.writeVarInt(rawSize);
                var compressedBuf = ZstdHelper.compress(connection, rawBuf);
                try {
                    this.bakedSize = compressedBuf.readableBytes();
                    logCompressRatio(rawSize, bakedSize);
                    buffer.writeBytes(compressedBuf);
                } finally {
                    compressedBuf.release();
                }
            } else {
                buffer.writeBytes(rawBuf);
                this.bakedSize = rawSize;
            }
            SimpleStatManager.outRaw(rawSize);
        } finally {
            rawBuf.release();
        }
    }

    private static void logCompressRatio(int rawSize, int compressedSize) {
        if (ConfigHelper.getConfigRead(NotEnoughBandwidthConfig.class).debugLog) {
            var log = "Packet aggregated and compressed: "
                    + rawSize
                    + " bytes -> "
                    + compressedSize
                    + " bytes ( "
                    + String.format("%.2f", 100f * compressedSize / rawSize)
                    + "%)";
            LogUtils.getLogger().debug(log);
        }
    }

    private void encodePackets(RegistryFriendlyByteBuf raw, AggregatedEncodePacket packet) {
        var type = packet.type;
        var d = PacketBufferFactory.wrap(
                ByteBufAllocator.DEFAULT.buffer(),
                raw.registryAccess(),
                raw.getConnectionType(),
                connection
        );
        try {
            if (!packet.encode(d, protocolInfo, connection.getSending())) {
                // Never emit a corrupted 0-byte subpacket stub; fall back to direct vanilla send!
                var fallback = packet.getRawPacket();
                if (fallback != null && connection != null && connection.isConnected()) {
                    connection.send(fallback);
                }
                return;
            }
            // p
            CustomPacketPrefixHelper.write(type, raw);
            // s + d
            raw.writeVarInt(d.readableBytes());
            raw.writeBytes(d);
        } finally {
            d.release();
        }
    }

    //----------------------------------------decode----------------------------------------
    private RegistryFriendlyByteBuf data;

    public PacketAggregationPacket(RegistryFriendlyByteBuf buffer) {
        this.protocolInfo = null;
        this.packetsToEncode = null;
        this.data = new RegistryFriendlyByteBuf(buffer.retainedDuplicate(), buffer.registryAccess(), buffer.getConnectionType());
        buffer.readerIndex(buffer.writerIndex());
    }

    //----------------------------------------handle----------------------------------------
    public void handler(IPayloadContext context) {
        try {
            this.connection = context.connection();
            SimpleStatManager.inRaw(bakedSize - data.readableBytes());
            if (data.readBoolean()) {
                int size = data.readVarInt();
                var decoded = ZstdHelper.decompress(connection, data, size);
                try {
                    unpack(new RegistryFriendlyByteBuf(decoded, data.registryAccess(), data.getConnectionType()), context);
                } finally {
                    decoded.release();
                }
            } else {
                unpack(data, context);
            }
        } finally {
            data.release();
        }
    }

    private void unpack(RegistryFriendlyByteBuf raw, IPayloadContext context) {
        SimpleStatManager.inRaw(raw.readableBytes());
        var protocol = context.connection().getInboundProtocol();
        var packets = new ArrayList<AggregatedDecodePacket>();
        while (raw.isReadable()) {
            if (packets.size() >= 16384) {
                throw new DecoderException("Too many NEB subpackets");
            }
            var type = CustomPacketPrefixHelper.read(raw);
            int size = raw.readVarInt();
            if (size < 0 || size > raw.readableBytes() || TYPE.id().equals(type)) {
                throw new DecoderException("Invalid NEB subpacket");
            }
            // Slices borrow raw until synchronous decoding finishes; preserve CreativeByteBuf if installed.
            var slice = PacketBufferFactory.wrap(
                    raw.readSlice(size),
                    raw.registryAccess(),
                    raw.getConnectionType(),
                    context.connection()
            );
            packets.add(new AggregatedDecodePacket(type, slice));
        }
        packets.forEach(packet -> packet.handle(protocol, context));
    }

    public int getBakedSize() {
        return bakedSize;
    }

    public void setBakedSize(int bakedSize) {
        this.bakedSize = bakedSize;
    }
}
