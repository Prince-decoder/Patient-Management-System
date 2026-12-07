package com.ashu.patientservice.Controller;

import com.ashu.patientservice.DTO.PatientDTO;
import com.ashu.patientservice.Model.Patient;
import com.ashu.patientservice.Service.PatientService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/patients")
public class PatientController {

    private PatientService patientService;
    PatientController(PatientService patientService) {
        this.patientService = patientService;
    }

    @GetMapping("findAll")
    public ResponseEntity<List<PatientDTO>> getAllPatients() {
        return new ResponseEntity<>(patientService.getPatients(), HttpStatus.OK);
    }

    @PostMapping("add")
    public ResponseEntity<PatientDTO> addPatient(@Valid @RequestBody PatientRequestDTO dto)
    {
        return ResponseEntity.accepted().body(patientService.setPatient(dto));
    }

    @PutMapping("{id}/update")
    public ResponseEntity<PatientDTO> updatPatient(@PathVariable UUID id,
                                                   @Valid @RequestBody PatientRequestDTO dto)
    {
        return ResponseEntity.accepted().body(patientService.updatePatient(id,dto));
    }

    @DeleteMapping("{id}/delete")
    public ResponseEntity<String> deletePatient(@PathVariable UUID id)
    {
        patientService.deletePatient(id);
        return ResponseEntity.ok("Deleted");
    }
}
