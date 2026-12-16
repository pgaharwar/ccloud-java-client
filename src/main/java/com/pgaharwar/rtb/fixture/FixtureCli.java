package com.pgaharwar.rtb.fixture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import com.pgaharwar.rtb.ProducerApplication;
import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.event.EventJson;
import com.pgaharwar.rtb.publish.EventPublisher;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import tools.jackson.databind.json.JsonMapper;

import static java.nio.file.StandardOpenOption.CREATE_NEW;

public final class FixtureCli {
    private FixtureCli() {}

    public static void run(String[] args) throws IOException {
        var json = new EventJson().jsonMapper();
        if (args.length == 4 && args[1].equals("generate")) {
            Fixture.generate(args[2]).save(Path.of(args[3]), json);
            return;
        }
        if (args.length < 5 || !List.of("initial", "full", "timeouts").contains(args[3])) throw usage();
        var fixture = Fixture.load(Path.of(args[2]), json);
        boolean timeoutsOnly = args[3].equals("timeouts");
        var selected = fixture.events().stream()
                .filter(event -> !timeoutsOnly || event.outcome() == Outcome.TIMEOUT).toList();
        Path report = Path.of(args[4] + ".json");
        if (args[1].equals("send") && args.length == 5) {
            send(selected, report, json);
        } else if (args[1].equals("check") && args.length == (args[3].equals("initial") ? 5 : 6)) {
            var result = json.readValue(Files.readString(report), FixturePublisher.Result.class);
            var previous = args.length == 6 ? FixtureCheck.read(Path.of(args[5] + ".tsv")) : null;
            FixtureCheck.read(Path.of(args[4] + ".tsv")).verify(fixture, selected, result, previous);
            System.out.printf("Verified %s: %d acknowledgments, 100 matching rows, 10 timeouts (10%%)%n",
                    fixture.runId(), selected.size());
        } else {
            throw usage();
        }
    }

    private static IllegalArgumentException usage() {
        return new IllegalArgumentException("fixture generate RUN_ID STEM | fixture send|check STEM initial|full|timeouts ATTEMPT [PREVIOUS]");
    }

    private static void send(List<BidRequestResultV1> events, Path report, JsonMapper json) throws IOException {
        Files.createDirectories(report.toAbsolutePath().getParent());
        // Reserve the evidence file before publishing. Never overwrite a previous attempt.
        try (var out = Files.newOutputStream(report, CREATE_NEW);
             var app = new SpringApplicationBuilder(ProducerApplication.class).web(WebApplicationType.NONE).run()) {
            var result = new FixturePublisher(app.getBean(EventPublisher.class)).send(events);
            json.writerWithDefaultPrettyPrinter().writeValue(out, result);
            System.out.printf("selected=%d acknowledged=%d unconfirmed=%d unsent=%d%n",
                    events.size(), result.receipts().size(), result.unconfirmed().size(), result.unsent());
            if (result.receipts().size() != events.size()) {
                throw new IllegalStateException("Incomplete delivery. Reconcile the saved report before retrying.");
            }
        }
    }
}
