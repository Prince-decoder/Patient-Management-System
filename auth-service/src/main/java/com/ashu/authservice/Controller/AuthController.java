package com.ashu.authservice.Controller;

import com.ashu.authservice.DTO.LoginRequestDTO;
import com.ashu.authservice.DTO.LoginResponseDTO;
import com.ashu.authservice.Model.UserRequestDTO;
import com.ashu.authservice.Service.AuthService;
import com.ashu.authservice.Service.UserService;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Optional;

@RestController
public class AuthController {

    private final AuthService authService;
    private final UserService userService;

    public AuthController(AuthService authService, UserService userService) {
        this.authService = authService;
        this.userService = userService;
    }
    @Operation(summary = "for generation of tokken")
    @PostMapping("/login")
    public ResponseEntity<LoginResponseDTO> login(@RequestBody @Valid LoginRequestDTO loginRequestDTO) {

        Optional<String> tokenOptional = authService.authenticate(loginRequestDTO);

        if(tokenOptional.isEmpty())
        {
            return new ResponseEntity<>(HttpStatus.UNAUTHORIZED);
        }
        String token = tokenOptional.get();
        LoginResponseDTO loginResponseDTO = new LoginResponseDTO(token);

        return ResponseEntity.ok(loginResponseDTO);
    }

    @Operation(summary = "Adding new user to Data base")
    @PostMapping("/register")
    public ResponseEntity<String> createUser (@RequestBody @Valid UserRequestDTO usr)
    {
        return userService.createUser(usr);
    }

    @Operation(summary = "Validate token")
    @GetMapping("/validate")
    public ResponseEntity<Void> validateToken(@Valid @RequestHeader("Authorization") String authHeader)
    {
        if (authHeader==null || !authHeader.startsWith("Bearer "))
        {
            return new ResponseEntity<>(HttpStatus.UNAUTHORIZED);
        }

        return authService.validateToken(authHeader.substring(7))
                ? ResponseEntity.ok().build()
                : ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
    }
}
