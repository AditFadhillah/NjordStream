package dk.njordstream.ais.ingestion;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/replay")
public class AisReplayController {
    private final AisReplayService replayService;

    public AisReplayController(AisReplayService replayService) {
        this.replayService = replayService;
    }

    @PostMapping("/start")
    public ResponseEntity<AisReplayStatus> start(
            @RequestParam(defaultValue = "0") long limit) {
        replayService.start(limit);
        return ResponseEntity.accepted().body(replayService.status());
    }

    @PostMapping("/stop")
    public AisReplayStatus stop() {
        replayService.stop();
        return replayService.status();
    }

    @PostMapping("/speed")
    public AisReplayStatus speed(@RequestParam double value) {
        replayService.setSpeed(value);
        return replayService.status();
    }

    @GetMapping
    public AisReplayStatus status() {
        return replayService.status();
    }
}
