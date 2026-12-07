package com.ashu.patientservice.mapper;

import com.ashu.patientservice.DTO.PatientDTO;
import com.ashu.patientservice.Model.Patient;

public class PatientMapper {

    public static PatientDTO toPatientDTO(Patient patient) {
        PatientDTO patientDTO = new PatientDTO();
        patientDTO.setId(patient.getId().toString());
        patientDTO.setName(patient.getName());
        patientDTO.setAddress(patient.getAddress());
        patientDTO.setEmail(patient.getEmail());
        patientDTO.setDateOfBirth(patient.getAddress());
        return patientDTO;
    }
}
