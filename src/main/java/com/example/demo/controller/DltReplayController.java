// package com.example.demo.controller;

// import com.example.demo.dto.DltReplayRequest;
// import com.example.demo.service.DltReplayService;
// import org.springframework.http.ResponseEntity;
// import org.springframework.web.bind.annotation.*;

// @RestController
// @RequestMapping("/dlt")
// public class DltReplayController {

//     private final DltReplayService dltReplayService;

//     public DltReplayController(DltReplayService dltReplayService) {
//         this.dltReplayService = dltReplayService;
//     }

//     @PostMapping("/replay")
//     public ResponseEntity<String> replay(
//             @RequestBody DltReplayRequest request) {

//         try {

//             dltReplayService.replay(
//                     request.getKey(),
//                     request.getPayload(),
//                     request.getOriginalTopic()
//             );

//             return ResponseEntity.ok(
//                     "DLT message replayed successfully"
//             );

//         } catch (Exception e) {

//             return ResponseEntity.internalServerError()
//                     .body("DLT replay failed: " + e.getMessage());
//         }
//     }
// }/


// package com.example.demo.controller;

// import com.example.demo.dto.DltReplayRequest;
// import com.example.demo.service.DltRecordReader;
// import org.apache.kafka.clients.consumer.ConsumerRecord;
// import org.springframework.http.ResponseEntity;
// import org.springframework.web.bind.annotation.*;

// @RestController
// @RequestMapping("/dlt")
// public class DltReplayController {

//     private final DltRecordReader dltRecordReader;

//     public DltReplayController(
//             DltRecordReader dltRecordReader) {

//         this.dltRecordReader = dltRecordReader;
//     }

//     @PostMapping("/replay")
//     public ResponseEntity<String> replay(
//             @RequestBody DltReplayRequest request) {

//         try {

//             ConsumerRecord<String, String> record =
//                     dltRecordReader.readRecord(
//                             request.getDltTopic(),
//                             request.getDltPartition(),
//                             request.getDltOffset()
//                     );
//                     int replayCount =
//         dltRecordReader.getReplayCount(record);

// System.out.println(
//         "Current replay count: " + replayCount
// );

//             System.out.println("========== DLT RECORD FOUND ==========");

//             System.out.println(
//                     "Topic: " + record.topic()
//             );

//             System.out.println(
//                     "Partition: " + record.partition()
//             );

//             System.out.println(
//                     "Offset: " + record.offset()
//             );

//             System.out.println(
//                     "Key: " + record.key()
//             );

//             System.out.println(
//                     "Payload: " + record.value()
//             );

//             System.out.println(
//                     "Headers: " + record.headers()
//             );

//             return ResponseEntity.ok(
//                     "DLT record found successfully"
//             );

//         } catch (Exception e) {

//             return ResponseEntity.internalServerError()
//                     .body(
//                             "DLT replay failed: "
//                                     + e.getMessage()
//                     );
//         }
//     }
// }


package com.example.demo.controller;

import com.example.demo.dto.DltReplayRequest;
import com.example.demo.service.DltRecordReader;
import com.example.demo.service.DltReplayService;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/dlt")
public class DltReplayController {

    private final DltRecordReader dltRecordReader;
        private final DltReplayService dltReplayService;
public DltReplayController(
        DltRecordReader dltRecordReader,
        DltReplayService dltReplayService) {

    this.dltRecordReader = dltRecordReader;
    this.dltReplayService = dltReplayService;
}

    @PostMapping("/replay")
    public ResponseEntity<String> replay(
            @RequestBody DltReplayRequest request) {

        try {

            ConsumerRecord<String, String> record =
                    dltRecordReader.readRecord(
                            request.getDltTopic(),
                            request.getDltPartition(),
                            request.getDltOffset()
                    );
                    int replayCount =
        dltRecordReader.getReplayCount(record);

System.out.println(
        "Current replay count: " + replayCount
);

            System.out.println("========== DLT RECORD FOUND ==========");

            System.out.println(
                    "Topic: " + record.topic()
            );

            System.out.println(
                    "Partition: " + record.partition()
            );

            System.out.println(
                    "Offset: " + record.offset()
            );

            System.out.println(
                    "Key: " + record.key()
            );

            System.out.println(
                    "Payload: " + record.value()
            );

            System.out.println(
                    "Headers: " + record.headers()
            );
        //     int replayCount =
        // dltRecordReader.getReplayCount(record);

String originalTopic =
        dltRecordReader.getOriginalTopic(record);

// System.out.println(
//         "Current replay count: " + replayCount);

System.out.println(
        "Original topic: " + originalTopic);

dltReplayService.replay(
        record.key(),
        record.value(),
        originalTopic,
        replayCount
);

            return ResponseEntity.ok(
                    "DLT record found successfully"
            );

        } catch (Exception e) {

            return ResponseEntity.internalServerError()
                    .body(
                            "DLT replay failed: "
                                    + e.getMessage()
                    );
        }
    }
}