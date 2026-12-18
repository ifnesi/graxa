package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.util.List;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class IdentityFilterTest {
    private final MockEnvironment env = new MockEnvironment();
    private final MockHttpServletRequest request = new MockHttpServletRequest();

    private IdentityFilter filter(String local) {
        var config = mock(DlqProperties.class);
        when(config.identity()).thenReturn(new DlqProperties.Identity(List.of("First", "Second"), local, null));
        return new IdentityFilter(config, env);
    }

    private void check(String local, String expected) throws Exception {
        var response = new MockHttpServletResponse();
        var filter = filter(local);
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(request));
        try {
            filter.doFilter(request, response, (req, res) -> response.getWriter().write(filter.user()));
            assertThat(response.getHeader("X-Frame-Options")).isEqualTo("DENY");
            assertThat(response.getHeader("Content-Security-Policy")).isEqualTo("frame-ancestors 'none'");
            assertThat(response.getStatus()).isEqualTo(expected == null ? 403 : 200);
            assertThat(response.getContentAsString()).isEqualTo(expected == null ? "" : expected);
        } finally {
            RequestContextHolder.resetRequestAttributes();
        }
    }

    @Test void requiresHeaderAndUsesConfiguredOrder() throws Exception {
        check(null, null);
        request.addHeader("Second", "email");
        check(null, "email");
        request.addHeader("First", "user");
        check(null, "user");
    }

    @Test void blankIdentityIsNotAUser() throws Exception {
        request.addHeader("First", "  ");
        check(null, null);
        request.addHeader("Second", " fallback ");
        check(null, "fallback");
    }

    @Test void localIdentityRequiresExplicitProfileOutsideKubernetes() throws Exception {
        assertThatThrownBy(() -> filter("developer")).hasMessageContaining("local-user");
        env.setActiveProfiles("local");
        assertThatThrownBy(() -> filter(null)).hasMessageContaining("local-user");
        request.addHeader("First", "untrusted");
        check("developer", "developer");
        env.setProperty("KUBERNETES_SERVICE_HOST", "");
        assertThatThrownBy(() -> filter("developer")).hasMessageContaining("KUBERNETES_SERVICE_HOST");
    }
}
