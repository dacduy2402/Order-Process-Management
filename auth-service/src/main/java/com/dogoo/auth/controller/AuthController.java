package com.dogoo.auth.controller;

import com.dogoo.auth.dto.AuthResponse;
import com.dogoo.auth.dto.LoginRequest;
import com.dogoo.auth.dto.RegisterRequest;
import com.dogoo.auth.service.AuthService;
import com.dogoo.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping
@RequiredArgsConstructor
public class AuthController {

    private final AuthService authService;

    @PostMapping("/register")
    public ApiResponse<AuthResponse> register(@RequestBody RegisterRequest request) {
        return ApiResponse.ok(authService.register(request));
    }

    @PostMapping("/login")
    public ApiResponse<AuthResponse> login(@RequestBody LoginRequest request) {
        return ApiResponse.ok(authService.login(request));
    }

    @GetMapping("/health")
    public String health() {
        return "Auth Service OK";
    }
}
