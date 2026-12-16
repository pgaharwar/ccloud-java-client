package com.pgaharwar.rtb.fixture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import com.pgaharwar.rtb.ProducerApplication;
import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.event.EventJson;
import com.pgaharwar.rtb.publish.EventPublisher;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;

import static java.nio.file.StandardOpenOption.CREATE_NEW;

public final class FixtureCli {
    private FixtureCli() {}

    public static void run(String[] args) throws IOException {
        var json = new EventJson().jsonMapper();
        if (args.length == 4 && args[1].equals("generate")) {
            Fixture.generate(args[2]).save(Path.of(args[3]), json);
            return;
        }
        if (args.length != 5 || !args[1].equals("send") || !Arrays.asList("all", "timeouts").contains(args[3])) {
            throw new IllegalArgumentException("fixture generate RUN_ID STEM | fixture send STEM all|timeouts REPORT.json");
        }
        var fixture = Fixture.load(Path.of(args[2]), json);
        var selected = fixture.events().stream()
                .filter(event -> args[3].equals("all") || event.outcome() == Outcome.TIMEOUT).toList();
        Path report = Path.of(args[4]);
        Files.createDirectories(report.toAbsolutePath().getParent());
        // Reserve a unique report before any send so a repeated command cannot overwrite evidence.
        try (var out = Files.newOutputStream(report, CREATE_NEW);
             var app = new SpringApplicationBuilder(ProducerApplication.class).web(WebApplicationType.NONE).run()) {
            var result = new FixturePublisher(app.getBean(EventPublisher.class)).send(selected);
            json.writerWithDefaultPrettyPrinter().writeValue(out, result);
            System.out.printf("run=%s selected=%d acknowledged=%d unconfirmed=%d unsent=%d%n",
                    fixture.runId(), selected.size(), result.receipts().size(), result.unconfirmed().size(), result.unsent());
            if (result.receipts().size() != selected.size()) {
                throw new IllegalStateException("Incomplete delivery. Reconcile the saved report before retrying.");
            }
        }
    }
}
