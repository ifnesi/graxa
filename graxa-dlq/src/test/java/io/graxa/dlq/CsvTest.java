package io.graxa.dlq;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.ZoneId;

import static org.assertj.core.api.Assertions.assertThat;

class CsvTest {
    @Test void quotesLikeRfc4180AndDefusesFormulas() {
        assertThat(Csv.cell(null)).isEmpty();
        assertThat(Csv.cell("plain")).isEqualTo("plain");
        assertThat(Csv.cell("a,b")).isEqualTo("\"a,b\"");
        assertThat(Csv.cell("say \"hi\"\nbye")).isEqualTo("\"say \"\"hi\"\"\nbye\"");
        assertThat(Csv.cell("=1+1")).isEqualTo("'=1+1");
        assertThat(Csv.cell("+1")).isEqualTo("'+1");
        assertThat(Csv.cell("-1")).isEqualTo("'-1");
        assertThat(Csv.cell("@SUM(A1)")).isEqualTo("'@SUM(A1)");
        assertThat(Csv.cell("\uFF1D1+1")).isEqualTo("'\uFF1D1+1");
        assertThat(Csv.cell("\uFF20x")).isEqualTo("'\uFF20x");
        assertThat(Csv.cell("\n=1")).isEqualTo("\"'\n=1\"");
        assertThat(Csv.cell("=HYPERLINK(\"x\",\"y\")")).isEqualTo("\"'=HYPERLINK(\"\"x\"\",\"\"y\"\")\"");
    }

    @Test void timesAndFileNamesUseTheUsersZone() {
        var at = Instant.parse("2026-12-21T10:15:30.123Z");
        var tokyo = ZoneId.of("Asia/Tokyo");
        assertThat(Csv.time(at, tokyo)).isEqualTo("2026-12-21T19:15:30.123+09:00");
        assertThat(Csv.time(null, tokyo)).isNull();
        assertThat(Csv.fileName("dead", "messages", at, tokyo)).isEqualTo("dead-messages-20261221-191530.csv");
    }
}
