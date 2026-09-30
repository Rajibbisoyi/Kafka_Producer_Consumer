// package com.example.demo.dto;

// public class DltReplayRequest {

//     private String key;
//     private String payload;
//     private String originalTopic;

//     public String getKey() {
//         return key;
//     }

//     public void setKey(String key) {
//         this.key = key;
//     }

//     public String getPayload() {
//         return payload;
//     }

//     public void setPayload(String payload) {
//         this.payload = payload;
//     }

//     public String getOriginalTopic() {
//         return originalTopic;
//     }

//     public void setOriginalTopic(String originalTopic) {
//         this.originalTopic = originalTopic;
//     }
// }


// ----------------------------------------------------------------changing the DTO for x-replay-count---------------------------------------------------------

package com.example.demo.dto;

public class DltReplayRequest {

    private String dltTopic;
    private int dltPartition;
    private long dltOffset;

    public String getDltTopic() {
        return dltTopic;
    }

    public void setDltTopic(String dltTopic) {
        this.dltTopic = dltTopic;
    }

    public int getDltPartition() {
        return dltPartition;
    }

    public void setDltPartition(int dltPartition) {
        this.dltPartition = dltPartition;
    }

    public long getDltOffset() {
        return dltOffset;
    }

    public void setDltOffset(long dltOffset) {
        this.dltOffset = dltOffset;
    }
}