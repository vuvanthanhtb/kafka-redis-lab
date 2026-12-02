package com.lab.kafkaredis.common;

import java.util.List;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.tags.Tag;

@RestController
@RequestMapping("/api/logs")
@Tag(name = "Logs", description = "Nhật ký kết quả phía consumer, ghi theo channel")
public class LogController {

    private final LabLog labLog;

    public LogController(LabLog labLog) {
        this.labLog = labLog;
    }

    /** Ví dụ: {@code GET /api/logs?channel=kafka.retry&limit=20} */
    @GetMapping
    public List<LabLog.Entry> list(@RequestParam(defaultValue = "") String channel,
                                   @RequestParam(defaultValue = "100") int limit) {
        return labLog.list(channel, limit);
    }

    @DeleteMapping
    public void clear() {
        labLog.clear();
    }
}
