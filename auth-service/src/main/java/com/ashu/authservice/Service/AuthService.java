package com.ashu.authservice.Service;

import com.ashu.authservice.DTO.LoginRequestDTO;
import com.ashu.authservice.DTO.LoginResponseDTO;
import com.ashu.authservice.Model.User;
import com.ashu.authservice.Model.UserDetail;
import com.ashu.authservice.Repository.UserRepository;
import com.ashu.authservice.Utill.JwtUtil;
import io.jsonwebtoken.JwtException;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class AuthService {


    private final UserService userService;
    private final AuthenticationManager authenticationManager;
    private final JwtUtil jwtUtil;

    public AuthService(UserService userService
            ,AuthenticationManager authenticationManager
            ,JwtUtil jwtUtil) {
        this.userService = userService;
        this.authenticationManager = authenticationManager;
        this.jwtUtil = jwtUtil;
    }

    public Optional<String> authenticate(LoginRequestDTO loginRequestDTO) {

        try {
            Authentication authentication = authenticationManager.authenticate(
                    new UsernamePasswordAuthenticationToken(loginRequestDTO.getEmail(),
                            loginRequestDTO.getPassword())
            );
            UserDetail userDetail = (UserDetail) authentication.getPrincipal();
            String role=userDetail.getAuthorities().iterator().next().getAuthority();
            return Optional.of(jwtUtil.generateToken(userDetail.getUsername(),role));
        }catch (AuthenticationException e){
            return Optional.empty();
        }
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
