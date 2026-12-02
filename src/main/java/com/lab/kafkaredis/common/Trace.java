package com.lab.kafkaredis.common;

import java.util.ArrayList;
import java.util.List;

/**
 * Ghi lại từng bước của một kịch bản demo (lệnh Redis/Kafka tương đương + kết quả)
 * để API trả về đúng trình tự đã chạy.
 */
public class Trace {

    public record Step(String command, Object result) {}

    private final String title;
    private final List<Step> steps = new ArrayList<>();

    public Trace(String title) {
        this.title = title;
    }

    public <T> T step(String command, T result) {
        steps.add(new Step(command, result));
        return result;
    }

    public void note(String text) {
        steps.add(new Step("# " + text, null));
    }

    public String getTitle() {
        return title;
    }

    public List<Step> getSteps() {
        return steps;
    }
}
