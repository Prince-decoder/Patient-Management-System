package com.ashu.patientservice.DTO;

import lombok.Data;

@Data

public class PatientDTO {
    private String id;
    private String name;
    private String email;
    private String dateOfBirth;
    private String address;
}
