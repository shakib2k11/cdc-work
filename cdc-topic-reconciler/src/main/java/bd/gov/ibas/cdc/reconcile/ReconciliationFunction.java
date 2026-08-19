package bd.gov.ibas.cdc.reconcile;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class ReconciliationFunction extends KeyedProcessFunction<String, ReconcileEvent, ReconcileEvent> {
    private final long stateTtlHours;
    private transient ValueState<Boolean> cdcSeen;
    private transient ValueState<Long> latestCdcScn;
    private transient Counter emittedCdc;
    private transient Counter emittedBackfill;
    private transient Counter droppedBackfill;
    private transient Counter missingScn;

    public ReconciliationFunction(long stateTtlHours) {
        this.stateTtlHours = stateTtlHours;
    }

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<Boolean> cdcSeenDescriptor = new ValueStateDescriptor<>("cdc-seen", Boolean.class);
        ValueStateDescriptor<Long> scnDescriptor = new ValueStateDescriptor<>("latest-cdc-scn", Long.class);
        if (stateTtlHours > 0) {
            StateTtlConfig ttlConfig = StateTtlConfig
                    .newBuilder(Time.hours(stateTtlHours))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .build();
            cdcSeenDescriptor.enableTimeToLive(ttlConfig);
            scnDescriptor.enableTimeToLive(ttlConfig);
        }
        cdcSeen = getRuntimeContext().getState(cdcSeenDescriptor);
        latestCdcScn = getRuntimeContext().getState(scnDescriptor);
        emittedCdc = getRuntimeContext().getMetricGroup().counter("emitted_cdc");
        emittedBackfill = getRuntimeContext().getMetricGroup().counter("emitted_backfill");
        droppedBackfill = getRuntimeContext().getMetricGroup().counter("dropped_backfill_stale");
        missingScn = getRuntimeContext().getMetricGroup().counter("missing_scn");
    }

    @Override
    public void processElement(ReconcileEvent event, Context context, Collector<ReconcileEvent> out) throws Exception {
        boolean hasCdc = Boolean.TRUE.equals(cdcSeen.value());
        Long currentCdcScn = latestCdcScn.value();

        if (event.getSourceType() == SourceType.CDC) {
            cdcSeen.update(Boolean.TRUE);
            Long eventScn = event.getScn();
            if (eventScn == null) {
                missingScn.inc();
            } else if (currentCdcScn == null || eventScn > currentCdcScn) {
                latestCdcScn.update(eventScn);
            }

            emittedCdc.inc();
            out.collect(event);
            return;
        }

        Long backfillScn = event.getScn();
        if (backfillScn == null) {
            missingScn.inc();
            if (hasCdc) {
                droppedBackfill.inc();
                return;
            }
        } else if (currentCdcScn != null && currentCdcScn >= backfillScn) {
            droppedBackfill.inc();
            return;
        } else if (hasCdc && currentCdcScn == null) {
            droppedBackfill.inc();
            return;
        }

        emittedBackfill.inc();
        out.collect(event);
    }
}
