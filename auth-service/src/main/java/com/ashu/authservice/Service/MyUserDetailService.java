package com.ashu.authservice.Service;

import com.ashu.authservice.Model.User;
import com.ashu.authservice.Model.UserDetail;
import com.ashu.authservice.Repository.UserRepository;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class MyUserDetailService implements UserDetailsService {

    private final UserRepository userRepository;
    public MyUserDetailService(UserRepository userRepository) {
        this.userRepository = userRepository;
    }


    @Override
    public UserDetails loadUserByUsername(String username) throws UsernameNotFoundException {
        try {
            Optional<User> user = userRepository.findByEmail(username);
            return new UserDetail(user.orElseThrow(()-> new UsernameNotFoundException("User not found with email: " + username)));
        }catch (UsernameNotFoundException e)
        {
            throw new UsernameNotFoundException("Email Not Found");
        }
    }
}
