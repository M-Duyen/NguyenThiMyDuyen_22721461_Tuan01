package com.example.nguyenthimyduyen_jwt.controller;

import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TestController {

    @GetMapping("/public/hello")
    public String publicHello() {
        return "Public API - no token required";
    }

    @GetMapping("/api/hello")
    public String secureHello(Authentication authentication) {
        return "Hello, " + authentication.getName();
    }
}
