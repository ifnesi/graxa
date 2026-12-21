package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.dialog.Dialog;
import com.vaadin.flow.component.html.Anchor;
import com.vaadin.flow.component.html.AnchorTarget;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.Image;
import com.vaadin.flow.component.html.Paragraph;
import com.vaadin.flow.component.icon.VaadinIcon;

import org.springframework.boot.info.BuildProperties;

/** What this app is, which build it runs, where its source is and its licence. Closes on a click outside. */
final class AboutDialog extends Dialog {
    static final String NAME = "Gx DLQ Manager";
    static final String SOURCE = "https://github.com/ifnesi/graxa";
    static final String LICENSE = "Apache License 2.0";

    AboutDialog(BuildProperties build) {
        setHeaderTitle("About " + NAME);
        addClassName("about");
        setWidth("28rem");
        setMaxWidth("90vw");
        var logo = new Image(Application.ICON, ""); // decorative: the name follows
        logo.addClassName("about-logo");
        var name = new Paragraph(NAME + " v" + build.getVersion());
        name.addClassName("about-name");
        var summary = new Paragraph("Browse, archive and re-drive Kafka dead-letter queues.");
        var source = new Anchor(SOURCE, "View source on GitHub");
        source.setTarget(AnchorTarget.BLANK);
        source.getElement().setAttribute("rel", "noopener noreferrer");
        source.add(VaadinIcon.EXTERNAL_LINK.create());
        source.addClassName("about-source");
        var head = new Div(logo, name, summary, source);
        head.addClassName("about-head");
        String commit = build.get("commit");
        var details = new Div(new Paragraph("Build: " + build.getVersion() + (commit == null ? "" : " (commit " + commit + ")")),
                new Paragraph("License: " + LICENSE));
        details.addClassName("about-details");
        add(head, details);
        getFooter().add(new Button("Close", e -> close()));
    }
}
