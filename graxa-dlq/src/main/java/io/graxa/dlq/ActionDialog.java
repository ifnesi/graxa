package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.dialog.Dialog;
import com.vaadin.flow.component.html.Paragraph;

import java.util.List;
import java.util.Map;

abstract class ActionDialog extends Dialog {
    final Button confirm;
    private final String action;

    ActionDialog(String action) {
        this.action = action;
        setHeaderTitle("Confirm " + action);
        setWidth("34rem");
        confirm = new Button(action);
        confirm.addClassName("primary");
        confirm.setDisableOnClick(true);
        getFooter().add(new Button("Cancel", e -> close()), confirm);
    }

    static String identify(DlqMessage message) {
        String key = DlqMessage.text(message.record().key());
        var ref = message.dlq().shareGroup() ? message.sourceRef() : null;
        // A header-only share group record: name the original it stands for.
        if (key == null && ref != null) return ref + " · " + message.id();
        return (key == null ? "(no key)" : key.isEmpty() ? "(empty key)" : key) + " · " + message.id();
    }

    void results(MainLayout app, List<DlqMessage> selected,
                 Map<DlqMessage.Location, RedriveService.Result> results) {
        removeAll();
        setHeaderTitle(action + " results");
        for (var message : selected) {
            var result = results.get(message.location());
            add(new Paragraph(identify(message) + " - " + result.outcome()
                    + (result.reason() == null ? "" : " · " + result.reason())));
        }
        getFooter().removeAll();
        getFooter().add(new Button("Close", click -> close()));
        app.refresh();
    }
}
