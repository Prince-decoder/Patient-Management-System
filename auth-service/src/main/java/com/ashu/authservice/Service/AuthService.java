package com.ashu.authservice.Service;

import com.ashu.authservice.DTO.LoginRequestDTO;
import com.ashu.authservice.DTO.LoginResponseDTO;
import com.ashu.authservice.Model.User;
import com.ashu.authservice.Repository.UserRepository;
import com.ashu.authservice.Utill.JwtUtil;
import io.jsonwebtoken.JwtException;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class AuthService {


    private final UserService userService;
    private final PasswordEncoder passwordEncoder;
    private final JwtUtil jwtUtil;

    public AuthService(UserService userService
            ,PasswordEncoder passwordEncoder
            ,JwtUtil jwtUtil) {
        this.userService = userService;
        this.passwordEncoder = passwordEncoder;
        this.jwtUtil = jwtUtil;
    }

    public Optional<String> authenticate(LoginRequestDTO loginRequestDTO) {
        Optional<String> token = userService
                .findByEmail(loginRequestDTO.getEmail())
                .filter(u-> passwordEncoder.matches(loginRequestDTO.getPassword(),u.getPassword()))
                .map(u-> jwtUtil.generateToken(u.getEmail(),u.getRole()));

        return token;
    }

    public boolean validateToken(String substring) {
        try {
            jwtUtil.validateToken(substring);
            return true;
        }catch (JwtException e)
        {
            return false;
        }
    }
}
