package io.graxa.dlq;

import com.vaadin.flow.component.UI;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.dom.JsFunction;
import com.vaadin.flow.function.DeploymentConfiguration;
import com.vaadin.flow.js.JsCall;
import com.vaadin.flow.server.VaadinSession;
import org.junit.jupiter.api.Test;
import org.xml.sax.InputSource;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.StringReader;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class XmlFormattingAuditTest {
    @Test void prettyXmlPreservesElementTextBesideAProcessingInstruction() throws Exception {
        var xml = "<sample><value><![CDATA[café]]><?sample ok?></value></sample>";
        var result = MessageFormatter.format(xml.getBytes(UTF_8), DlqProperties.ValueFormat.XML, 1024);

        assertEquals(xml, result.raw());
        assertNotNull(result.pretty());
        assertEquals(elementText(xml), elementText(result.pretty()), "Exact text content of value");
    }

    @Test void attachingCopyForATruncatedPreviewDoesNotQueueTheFullValue() throws Exception {
        String raw = "<sample>" + "x".repeat(300_000) + "</sample>";
        assertEquals(256 * 1024, MessageFormatter.preview(raw, 256 * 1024).length());
        var copy = MessageDrawer.class.getDeclaredMethod("copy", String.class);
        copy.setAccessible(true);
        var session = mock(VaadinSession.class);
        var config = mock(DeploymentConfiguration.class);
        when(session.hasLock()).thenReturn(true);
        when(session.getConfiguration()).thenReturn(config);
        when(config.isProductionMode()).thenReturn(true);

        var ui = new UI();
        ui.getInternals().setSession(session);
        UI.setCurrent(ui);
        try {
            ui.add((Button) copy.invoke(null, raw));
            ui.getInternals().getStateTree().runExecutionsBeforeClientResponse();
            boolean queued = ui.getInternals().dumpPendingJavaScriptInvocations().stream()
                    .map(pending -> pending.getInvocation().getParameters())
                    .anyMatch(parameters -> containsRawValue(parameters, raw));

            assertFalse(queued, "The initial client response queues all " + raw.length() + " characters for Copy");
        } finally {
            UI.setCurrent(null);
        }
    }

    private static boolean containsRawValue(Object parameter, String raw) {
        return switch (parameter) {
            case String text -> raw.equals(text);
            case JsFunction function -> containsRawValue(function.getCaptures(), raw)
                    || containsRawValue(function.getDeclaredCall(), raw);
            case JsCall call -> containsRawValue(call.arguments(), raw);
            case List<?> values -> values.stream().anyMatch(item -> containsRawValue(item, raw));
            case null, default -> false;
        };
    }

    private static String elementText(String xml) throws Exception {
        var factory = DocumentBuilderFactory.newDefaultInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        var document = factory.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
        return document.getElementsByTagName("value").item(0).getTextContent();
    }
}
