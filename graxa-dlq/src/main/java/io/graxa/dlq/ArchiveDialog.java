package io.graxa.dlq;

import com.vaadin.flow.component.html.Paragraph;
import com.vaadin.flow.component.textfield.TextArea;

import java.util.List;

class ArchiveDialog extends ActionDialog {
    ArchiveDialog(MainLayout app, List<DlqMessage> selected, RedriveService service, String user, boolean archive) {
        super(archive ? "Archive" : "Unarchive");
        add(new Paragraph(confirm.getText() + " " + selected.size() + (selected.size() == 1 ? " selected message?" : " selected messages?")));
        selected.forEach(m -> add(new Paragraph(identify(m))));
        var note = new TextArea("Archive note (optional)");
        boolean validSelection = !selected.isEmpty() && selected.size() <= app.config.ui().maxRedrive();
        confirm.setEnabled(validSelection);
        if (archive) {
            add(new Paragraph("Already archived messages keep their existing note."));
            int limit = app.config.ui().archiveNoteLimit();
            // No request per keystroke: the browser stops at the limit and shows the n/limit counter
            // itself; the value reaches the server when the field loses focus (before a click on the
            // confirm button) and RedriveService still rejects a longer note.
            note.setMaxLength(limit);
            note.setManualValidation(true);
            note.setErrorMessage("Archive note must be at most " + limit + " characters.");
            note.addValueChangeListener(e -> {
                int length = e.getValue().length();
                note.setInvalid(length > limit);
                confirm.setEnabled(validSelection && length <= limit);
            });
            note.setWidthFull();
            add(note);
        } else add(new Paragraph("This clears the archive flag and note. Re-drive details are kept."));
        confirm.addClickListener(e -> results(app, selected, service.archive(selected.getFirst().dlq().topic(),
                selected.stream().map(DlqMessage::location).toList(), archive, user, note.getValue())));
    }
}
