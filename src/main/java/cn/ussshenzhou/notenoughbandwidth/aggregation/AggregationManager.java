package cn.ussshenzhou.notenoughbandwidth.aggregation;

import cn.ussshenzhou.notenoughbandwidth.NotEnoughBandwidthConfig;
import cn.ussshenzhou.notenoughbandwidth.indextype.CustomPacketPrefixHelper;
import cn.ussshenzhou.notenoughbandwidth.util.PacketBufferFactory;
import cn.ussshenzhou.notenoughbandwidth.util.PacketUtil;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.mojang.logging.LogUtils;
import net.minecraft.core.RegistryAccess;
import net.minecraft.network.Connection;
import net.minecraft.network.FriendlyByteBuf;
import net.minecraft.network.PacketEncoder;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
import net.minecraft.network.protocol.common.ClientboundCustomPayloadPacket;
import net.minecraft.network.protocol.common.ServerboundCustomPayloadPacket;
import net.minecraft.server.network.ServerGamePacketListenerImpl;
import net.neoforged.neoforge.common.extensions.ICommonPacketListener;

import javax.annotation.Nullable;
import java.util.*;
import java.util.concurrent.*;

/**
 * @author USS_Shenzhou
 */
public class AggregationManager {
    private static final WeakHashMap<Connection, ArrayList<AggregatedEncodePacket>> PACKET_BUFFER = new WeakHashMap<>();
    private static final ScheduledExecutorService TIMER = Executors.newSingleThreadScheduledExecutor(new ThreadFactoryBuilder().setNameFormat("NEB-Flush-thread").setDaemon(true).build());
    private static final ArrayList<ScheduledFuture<?>> TASKS = new ArrayList<>();
    private static volatile boolean initialized = false;

    public synchronized static void init() {
        if (initialized) {
            return;
        }
        initialized = false;
        PACKET_BUFFER.clear();
        TASKS.forEach(task -> task.cancel(false));
        TASKS.clear();
        TASKS.add(TIMER.scheduleAtFixedRate(AggregationManager::flush, 0, AggregationFlushHelper.getFlushPeriodInMilliseconds(), TimeUnit.MILLISECONDS));
        initialized = true;
    }

    public synchronized static void takeOver(Packet<?> packet, Connection connection) {
        var type = PacketUtil.getTrueType(packet);
        PACKET_BUFFER.computeIfAbsent(connection, _ -> new ArrayList<>()).add(new AggregatedEncodePacket(packet, type));
    }

    private synchronized static void flush() {
        PACKET_BUFFER.entrySet().removeIf(e -> !e.getKey().isConnected());
        PACKET_BUFFER.forEach(AggregationManager::flushInternal);
    }

    public synchronized static void flushConnection(Connection connection) {
        flushInternal(connection, PACKET_BUFFER.get(connection));
    }

    private static void flushInternal(Connection connection, @Nullable ArrayList<AggregatedEncodePacket> packets) {
        if (packets == null || packets.isEmpty()) {
            return;
        }
        var pending = new ArrayList<>(packets);
        packets.clear();
        // Serialize the whole batch on the channel thread, including Zstd context updates.
        var loop = connection.channel().eventLoop();
        if (loop.inEventLoop()) {
            writePending(connection, pending);
            return;
        }
        try {
            loop.execute(() -> writePending(connection, pending));
        } catch (RejectedExecutionException e) {
            // A closing channel must not cancel the periodic flush for other players.
            LogUtils.getLogger().debug("NEB channel closed while scheduling a flush", e);
        }
    }

    private static void writePending(Connection connection, List<AggregatedEncodePacket> pending) {
        var channel = connection.channel();
        if (!channel.isActive()) {
            return;
        }
        var raw = channel.alloc().directBuffer();
        var header = new FriendlyByteBuf(channel.alloc().buffer());
        try {
            var encoder = channel.pipeline().get(PacketEncoder.class);
            if (encoder == null || !(connection.getPacketListener() instanceof ICommonPacketListener listener)) {
                throw new IllegalStateException("Missing NEB play encoder or listener");
            }
            if (encoder.getProtocolInfo().id() != net.minecraft.network.ConnectionProtocol.PLAY) {
                throw new IllegalStateException("NEB batch outside the play protocol");
            }
            var registries = connection.getSending() == PacketFlow.CLIENTBOUND
                    ? ((ServerGamePacketListenerImpl) listener).player.registryAccess()
                    : ClientRegistries.get(listener);
            var batches = new BatchWriter(raw, NotEnoughBandwidthConfig.get().getMaxPacketSize(), bytes -> {
                var payload = new PacketAggregationPacket(bytes, connection);
                channel.write(connection.getSending() == PacketFlow.CLIENTBOUND
                        ? new ClientboundCustomPayloadPacket(payload)
                        : new ServerboundCustomPayloadPacket(payload), channel.voidPromise());
            });
            for (var packet : pending) {
                var body = PacketBufferFactory.wrap(channel.alloc().buffer(), registries, listener.getConnectionType(), connection);
                try {
                    if (packet.encode(body, encoder.getProtocolInfo(), connection.getSending())) {
                        header.clear();
                        CustomPacketPrefixHelper.write(packet.type, header);
                        header.writeVarInt(body.readableBytes());
                        if (batches.append(header, body)) {
                            continue;
                        }
                        LogUtils.getLogger().warn("Sending oversized NEB subpacket {} ({} bytes) separately", packet.type, body.readableBytes());
                    }
                    // Bypass Connection.send to avoid re-aggregating the fallback.
                    batches.flush();
                    channel.write(packet.getRawPacket(), channel.voidPromise());
                } finally {
                    body.release();
                }
            }
            batches.flush();
            channel.flush();
        } catch (Exception e) {
            channel.pipeline().fireExceptionCaught(e);
        } finally {
            header.release();
            raw.release();
        }
    }

    // Keep client-only classes out of the dedicated server class loader.
    private static class ClientRegistries {
        static RegistryAccess get(ICommonPacketListener listener) {
            return ((net.minecraft.client.multiplayer.ClientPacketListener) listener).registryAccess();
        }
    }
}
