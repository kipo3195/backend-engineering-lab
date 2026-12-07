import java.util.Map;

public record PolicySnapshot(boolean globalEnabled, Map<String, Boolean> featurePolicies) {
    public PolicySnapshot {
        // 간결 생성자, 불변성 보장을 위해 Map.copyOf()를 사용하여 featurePolicies를 복사
        featurePolicies = Map.copyOf(featurePolicies);
    }

    public PolicySnapshot(boolean globalEnabled, boolean featureEnabled) {
        this(globalEnabled, Map.of("message", featureEnabled));
    }

    public boolean featureEnabled() {
        return featurePolicies.getOrDefault("message", false);
    }
}
