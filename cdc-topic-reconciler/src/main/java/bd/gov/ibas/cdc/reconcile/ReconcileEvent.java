package bd.gov.ibas.cdc.reconcile;

import java.io.Serializable;
import java.util.Arrays;

public class ReconcileEvent implements Serializable {
    private SourceType sourceType;
    private String keyStateId;
    private byte[] keyBytes;
    private byte[] valueBytes;
    private Long scn;
    private String sourceTopic;
    private int sourcePartition;
    private long sourceOffset;
    private long kafkaTimestamp;

    public ReconcileEvent() {
    }

    public ReconcileEvent(
            SourceType sourceType,
            String keyStateId,
            byte[] keyBytes,
            byte[] valueBytes,
            Long scn,
            String sourceTopic,
            int sourcePartition,
            long sourceOffset,
            long kafkaTimestamp) {
        this.sourceType = sourceType;
        this.keyStateId = keyStateId;
        this.keyBytes = keyBytes;
        this.valueBytes = valueBytes;
        this.scn = scn;
        this.sourceTopic = sourceTopic;
        this.sourcePartition = sourcePartition;
        this.sourceOffset = sourceOffset;
        this.kafkaTimestamp = kafkaTimestamp;
    }

    public SourceType getSourceType() {
        return sourceType;
    }

    public void setSourceType(SourceType sourceType) {
        this.sourceType = sourceType;
    }

    public String getKeyStateId() {
        return keyStateId;
    }

    public void setKeyStateId(String keyStateId) {
        this.keyStateId = keyStateId;
    }

    public byte[] getKeyBytes() {
        return keyBytes;
    }

    public void setKeyBytes(byte[] keyBytes) {
        this.keyBytes = keyBytes;
    }

    public byte[] getValueBytes() {
        return valueBytes;
    }

    public void setValueBytes(byte[] valueBytes) {
        this.valueBytes = valueBytes;
    }

    public Long getScn() {
        return scn;
    }

    public void setScn(Long scn) {
        this.scn = scn;
    }

    public String getSourceTopic() {
        return sourceTopic;
    }

    public void setSourceTopic(String sourceTopic) {
        this.sourceTopic = sourceTopic;
    }

    public int getSourcePartition() {
        return sourcePartition;
    }

    public void setSourcePartition(int sourcePartition) {
        this.sourcePartition = sourcePartition;
    }

    public long getSourceOffset() {
        return sourceOffset;
    }

    public void setSourceOffset(long sourceOffset) {
        this.sourceOffset = sourceOffset;
    }

    public long getKafkaTimestamp() {
        return kafkaTimestamp;
    }

    public void setKafkaTimestamp(long kafkaTimestamp) {
        this.kafkaTimestamp = kafkaTimestamp;
    }

    @Override
    public String toString() {
        return "ReconcileEvent{"
                + "sourceType=" + sourceType
                + ", scn=" + scn
                + ", sourceTopic='" + sourceTopic + '\''
                + ", sourcePartition=" + sourcePartition
                + ", sourceOffset=" + sourceOffset
                + ", keyBytes=" + (keyBytes == null ? 0 : keyBytes.length)
                + ", valueBytes=" + (valueBytes == null ? 0 : valueBytes.length)
                + '}';
    }

    public ReconcileEvent copy() {
        return new ReconcileEvent(
                sourceType,
                keyStateId,
                keyBytes == null ? null : Arrays.copyOf(keyBytes, keyBytes.length),
                valueBytes == null ? null : Arrays.copyOf(valueBytes, valueBytes.length),
                scn,
                sourceTopic,
                sourcePartition,
                sourceOffset,
                kafkaTimestamp);
    }
}
