package io.graxa.dlq;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class IdentityFilter extends OncePerRequestFilter implements Identity {
    private static final String USER = IdentityFilter.class.getName();
    private final DlqProperties.Identity identity;

    IdentityFilter(DlqProperties config, Environment env) {
        identity = config.identity();
        boolean local = env.matchesProfiles("local");
        if (local && env.containsProperty("KUBERNETES_SERVICE_HOST"))
            throw new IllegalStateException("The local profile is forbidden when KUBERNETES_SERVICE_HOST is set");
        if (local && (identity.localUser() == null || identity.localUser().isBlank()))
            throw new IllegalStateException("graxa-dlq.identity.local-user is required with the local profile");
        if (!local && identity.localUser() != null)
            throw new IllegalStateException("graxa-dlq.identity.local-user requires the local profile");
    }

    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                               FilterChain chain) throws ServletException, IOException {
        response.setHeader("X-Frame-Options", "DENY");
        response.setHeader("Content-Security-Policy", "frame-ancestors 'none'");
        String user = identity.localUser();
        if (user == null) {
            for (String header : identity.userHeaders()) {
                String value = request.getHeader(header);
                if (value != null && !value.isBlank()) {
                    user = value.strip();
                    break;
                }
            }
        }
        if (user == null) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            return;
        }
        request.setAttribute(USER, user);
        chain.doFilter(request, response);
    }

    @Override public String user() {
        var attributes = (ServletRequestAttributes) RequestContextHolder.currentRequestAttributes();
        var user = (String) attributes.getRequest().getAttribute(USER);
        if (user == null) throw new IllegalStateException("Missing authenticated user");
        return user;
    }
}
