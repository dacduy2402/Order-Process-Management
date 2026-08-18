package com.dogoo.auth.service;

import com.dogoo.auth.dto.AuthResponse;
import com.dogoo.auth.dto.LoginRequest;
import com.dogoo.auth.dto.RegisterRequest;
import com.dogoo.auth.entity.User;
import com.dogoo.auth.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class AuthService {

    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtService jwtService;

    public AuthResponse register(RegisterRequest request) {
        if (userRepository.existsByUsername(request.username())) {
            throw new RuntimeException("Username already exists");
        }

        User user = new User();
        user.setUsername(request.username());
        user.setPassword(passwordEncoder.encode(request.password()));
        user.setRole("USER");
        user = userRepository.save(user);

        String token = jwtService.generateToken(String.valueOf(user.getId()));
        return new AuthResponse(token, user.getId(), user.getUsername(), user.getRole());
    }

    public AuthResponse login(LoginRequest request) {
        User user = userRepository.findByUsername(request.username())
                .orElseThrow(() -> new RuntimeException("Invalid credentials"));

        if (!passwordEncoder.matches(request.password(), user.getPassword())) {
            throw new RuntimeException("Invalid credentials");
        }

        String token = jwtService.generateToken(String.valueOf(user.getId()));
        return new AuthResponse(token, user.getId(), user.getUsername(), user.getRole());
    }
}
