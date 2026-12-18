package io.graxa.dlq;

import com.vaadin.flow.component.dependency.StyleSheet;
import com.vaadin.flow.component.page.AppShellConfigurator;
import com.vaadin.flow.server.AppShellSettings;
import com.vaadin.flow.theme.lumo.Lumo;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@StyleSheet(Lumo.STYLESHEET)
@StyleSheet("dlq.css")
public class Application implements AppShellConfigurator {
    /** Served from META-INF/resources/icons/: the Graxa "Gx" mark (docs/favicon.png). */
    static final String ICON = "icons/favicon.png";

    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }

    @Override
    public void configurePage(AppShellSettings settings) {
        settings.addFavIcon("icon", ICON, "256x171");
        settings.addLink("apple-touch-icon", ICON);
    }
}
