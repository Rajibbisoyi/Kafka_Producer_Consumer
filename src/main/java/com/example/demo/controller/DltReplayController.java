package com.example.demo.controller;

import com.example.demo.dto.DltReplayRequest;
import com.example.demo.service.DltReplayService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/dlt")
public class DltReplayController {

    private final DltReplayService dltReplayService;

    public DltReplayController(DltReplayService dltReplayService) {
        this.dltReplayService = dltReplayService;
    }

    @PostMapping("/replay")
    public ResponseEntity<String> replay(
            @RequestBody DltReplayRequest request) {

        try {

            dltReplayService.replay(
                    request.getKey(),
                    request.getPayload(),
                    request.getOriginalTopic()
            );

            return ResponseEntity.ok(
                    "DLT message replayed successfully"
            );

        } catch (Exception e) {

            return ResponseEntity.internalServerError()
                    .body("DLT replay failed: " + e.getMessage());
        }
    }
}